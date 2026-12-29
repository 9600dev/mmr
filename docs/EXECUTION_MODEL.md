# The execution model

A sequence-level model check of the order-placement path: the real `trader.sdk.MMR`,
RPC handlers, `Trader`, `TradeExecutioner`, risk gate, journals and `ib_async`, driven
through every sequence of a stated alphabet to a stated depth against a simulated IB
gateway, and judged at the broker's socket by a specification that imports none of it.

This document is for the person who runs it, reads what it says, or changes it. It
states the claim, exactly what the claim does not cover, how to run each gate, how to
read a verdict, what to do when something is red, how to add a symbol, a rule or a
seed, and the findings that are pinned today.

Contents: [1 the claim](#1-the-claim) · [2 what it cannot show](#2-what-it-cannot-show) ·
[3 the pieces](#3-the-pieces) · [4 running it](#4-running-it) · [5 the tally](#5-the-tally) ·
[6 reading a verdict](#6-reading-a-verdict) · [7 triage](#7-triage-when-something-is-red) ·
[8 adding to it](#8-adding-to-it) · [9 changing the specification](#9-changing-the-specification) ·
[10 pinned findings](#10-pinned-findings) · [11 not built yet](#11-not-built-yet)

---

## 1. The claim

For every scenario in the catalogue (a world with nothing or one thing wrong, a starting
inventory, a broker of one disposition, a boot interleaving) and **every** sequence of at
most `depth` symbols of the scenario's alphabet in which each symbol applies when its turn
comes, the real order path, driven against the simulated gateway, produces **no verdict**
from the specification, other than verdicts that a pinned finding answers for: by an exact
predicate on the structured record, counted, and within a ceiling that is on record for
that sequence.

Nothing is sampled. The sequences are `itertools.product` over the alphabet's declared
order, shortest first, so a failure names the shortest sequence that shows it.

| Tier | What is explored | Size (pinned in `tests/execution_model/expected_counts.json`) |
|---|---|---|
| 1 | 26 scenarios: depth 2 where opening is allowed (10), depth 1 under each world that refuses new exposure (16). Three kinds of broker: prompt, ack-held, cancel-late. The event table is kept in memory. | 538 sequences in 26 scenarios |
| 2 | Tier 1's scenarios at the depth they have there, and 95 more: depth 3 where opening is allowed (35), depth 2 under each world that refuses new exposure (56), and the four that complete the pair matrix, which are 2 deep. All nine kinds of broker, both instruments, both boot interleavings. Production's own event table (DuckDB). | 15,940 sequences in 121 scenarios |
| 3 | Tier 2's scenarios, and 31 more: the two exit families at depth 3 under each world that refuses new exposure; and the soak's walks. Not the gate, and run by nothing on a schedule: it runs when somebody types `scripts/run_execution_model.sh tier3`. | 27,897 sequences in 152 scenarios |

`tests/test_execution_model_docs.py` computes every number of those rows from the
catalogue's own scenarios, so that the bound that is claimed is the bound that is explored.

Around the exploration sit five supports. Each is a separate gate with its own command
(section 4):

1. **The single-step product.** Every catalogued caller action, in each of eighteen worlds
   (the nominal one, the extended session, and sixteen with one thing wrong), from every
   starting inventory at which it applies: 2,086 cells in tier 1, and in tier 2 the full
   product (120 symbols x 8 starts x 18 worlds is 17,280 pairs: 15,876 of them cells, and
   1,404 idle, a symbol that does not apply at a start being no cell).
   `tests/test_execution_model_table.py`.
   **Two findings are pinned here by the product's record and by no predicate.** In the two
   worlds where the broker leaves a read unanswered their verdicts *stand*, the worlds'
   tests pass, and what holds the verdicts is the world's record, to the count and to the
   digest.
2. **The chokepoint table.** Every combination of token kind x gate record x order shape x
   account x contract x restored database handed to the real placement chokepoint: 9,750
   cells, of which the restated rule places 840.
   `tests/invariants/test_execution_chokepoint_table.py`.
   **Eight things are set aside from its columns**, because the specification and the
   chokepoint disagree about them wherever the chokepoint places an order with one (for five
   of them that is 42 of the 50 cells each is in: section 10). Each is held by a green test
   to exactly what its finding says, and the verdicts of those cells stand in it. (They were
   nine until 2026-12-22: a trailing stop that states no trail is refused by the chokepoint
   since then, and is a value of the order column.)
3. **The specification's own obligations**, on the specification alone: every clause of
   every rule (19 rules, 52 clauses) has a hand-made trace that produces exactly it and a
   neighbour that produces nothing, and the envelope (I2) survives every fill.
   `tests/invariants/test_execution_spec.py`.
4. **The kill matrix.** Every seeded defect, put back into a copy of the tree one at a
   time, is named by the rule that names its harm: 81 rows, of which 71 are kills, 6 are
   declared gaps of the harness and 4 are controls. `scripts/execution_kill_matrix.py`.
5. **The reach ledger.** Which branches of the ten placement functions the exploration
   takes (589 of 1,118), and a signed line for each one it does not.
   `scripts/execution_reach.py`.
   **It is of the ten functions as they are on the trunk, and of nothing a function hands
   on.** It was taken again twice on 2026-12-15: on the tree that holds the fix units and the
   verification packages (431 of 750; it had been 395 of 640 on the tree the model was built
   on: 98 decisions came with the fix units and 43 went), and on the trunk of
   `fast-batch-17` (81 decisions more, net, 42 of them the reduction coordinator's: section
   10, "What the second trunk changed"). And a third time on 2026-12-16, on the trunk of
   `fast-batch-26` (96 decisions more, 32 of them the direct path's: section 10, "What the
   third trunk changed"). And a fourth, the same day, with three units that build the
   owner's answers of that day on the tree: no decision more or fewer, and every decision
   on another line (section 10, "What the units of 2026-12-16 changed"). And a fifth, in the
   last pass of that day, after the reviews of two of those units had added six commits of
   production code: no decision more or fewer again, and 420 of the 552 decisions on
   another line (the same section). Twenty-two of the
   decisions that went the first time
   were moved by the verification packages out of five placement functions into pure
   kernels: what an opening order is valued at, what a resize may send, whether a gate
   record authorises an opening, which working orders are alternatives of one another. **The
   ledger does not follow them.** What a function decides about a kernel's answer is
   measured; which way the kernel went inside is not. Those decisions are held by another
   kind of evidence (their `deal` contracts, CrossHair, a property file each under
   `tests/invariants/`, and the seeds of the kill matrix that are made inside them; not by
   the mutation floor, which lists none of the four modules). The script says which
   decisions and why they are not added (`scripts/execution_reach.py`, "WHAT LEFT THE TEN
   FUNCTIONS"), and `tests/test_execution_reach.py` holds what it says to the tree.

**So a green run carries verdicts of the strict specification in three ways, and a tally
counts only the first under `answered`**: answered for by a predicate (the exploration, and
most of the product); pinned by a record (the product's two findings); held by a green
test of their own (what the chokepoint table sets aside). The second and the third are in a
tally under `stood`, in tests that *passed*. Section 10 has every figure.

Beneath all of it, unchanged, are the existing proofs of the pure decisions this path
calls (`deal` contracts, CrossHair, mutation testing: see CLAUDE.md, "Verification
toolchain"). The argument is compositional: the kernels are proved in isolation, and this
is bounded evidence that the orchestration around them uses them inside the envelope the
specification states at the wire.

**It is not a proof.** The next section says what it does not cover.

---

## 2. What it cannot show

Read this before quoting a green run to anyone.

* **It is bounded.** Depth 3 where opening is allowed and depth 2 under a world that
  refuses new exposure (3 there for the two exit families, and only in tier 3, which is
  not the gate); two instruments; three order quantities (40, 100, 150) against four
  starting positions (flat, long 100, short 100, long 37); sixteen worlds with one thing
  wrong, and in tier 2 eight of the 120 pairs of them and two of the 560 triples. A defect
  that needs a fourth step, a third instrument, a fractional quantity or a spread is not
  found. "Every sequence" is every sequence over an alphabet somebody chose: 58 of the
  catalogue's 120 caller actions are in no alphabet, and only the single-step product
  holds them.
* **The broker is a model.** `tests/execution_model/gateway.py` is not IBKR. A model that
  is wrong about IBKR in the direction the code is wrong passes; one that is wrong the
  other way reports defects that are not there. Every behaviour it has without a
  measurement is a row of `tests/execution_model/UNVERIFIED.md`, and a verdict that stands
  is tagged with the rows its world rested on. Replaying a recorded paper-gateway session
  against the gateway (section 11) has not been done. One thing has been measured that the
  nine brokers of the catalogue do NOT do: the order of the gateway's messages around a
  fill (the old size once more after a fill that opens a position, and the true one a
  second and a half later; the new size before the fill's own status after any other
  fill). One broker of the simulated gateway sends them so, and no scenario explores
  against it: sequences are staged against it by hand (section 10, "What unit W1
  changed"). And that broker is known to differ from the gateway in WHICH fill it reports
  late: it does so after every fill of a flat position, and the gateway, measured again
  on 2026-12-19 on about forty fills, did so only after the first fill in a name that its
  position list had no row for (section 11). **The paper smoke test stays necessary.**
* **One request at a time.** Two RPCs racing for the order lock are not explored. Thread
  schedules inside the lifecycle tracker are not explored at all: the harness waits for
  threads, it does not schedule them.
* **Graceful death only.** A restart is `Trader.shutdown()` and a new process on the same
  files; journals are flushed first. A process killed at an await is not modelled.
* **The date is real.** The risk gate's hourly and daily windows do not age with virtual
  time; the limits are set where they cannot bind unless a scenario says so.
* **I1b observes the implementation's own gate.** It can say the gate was shown too little.
  It cannot say the gate's arithmetic is right: that is the kernel properties' job.
* **The specification is behind the owner's decision 4 in two places, and the catalogue
  reaches neither.** Since D36 and D57 the exits a request cancelled are put back when the
  broker rejects the request, no larger than the position. The rule that reads a put-back
  (`Spec._put_back`) takes a frame for one only when the request does not need it and it is
  the cancelled order again TO THE SHARE: a put-back with the request's own side, type and
  price is counted as part of the request, and one that is cut to the position is a new
  order. The catalogue's 20 sequences with a put-back have neither, so the gate is green;
  three symbols outside them the rule says I6, I1b, I12 and I5f of what the decision asks
  for. Held as exact observations and not revised (section 10, "What a put-back brings
  back"; section 11). **And it is behind his answer B of 2026-12-16 in the same rule**: a
  stop whose cancellation the operator had asked for is restored when the request that
  displaced it is rejected, and the reply says so; `Spec._put_back` owes such an order no
  put-back, and says I6 and I1b (I1a at the protective door) of it. Three strict pins hold
  that, on three doors: FN-E's own pinned sequence (a replacement protective order) and
  two sequences in the reach ledger's file (a direct and an approved close). No scenario
  of the catalogue has any of them (section 10, "What the units of 2026-12-16 changed").
* **Tier 1 runs on an in-memory event table.** Its claim rests on tier 2 exploring the same
  scenarios on DuckDB and coming to the same record, to the digest.
* **Not in the loop at all:** the RPC transport (the ZMQ socket, transport faults and the
  client's side of a deadline; the server's dispatch, the codec and the error reply are
  production's own and are in it), everything that is published (tickers, PnL, book
  updates), the strategy service, the CLI, market-data streaming, position sizing, FX,
  options, futures, amount-sized orders, non-USD instruments, GTD orders. **The
  AutoExecutor is not in the loop**: the never-oversell clamp, the protective stop and
  strategy attribution are outside every claim here, and the seeded defect for the clamp
  (row D2 of the kill matrix) is a declared survivor.
* **Four more things are not as they are in production.** ib_async's request pacing is
  off (45 requests a second: a frame queued behind the throttle after `placeOrder` returned
  is not seen; one family of the soak turns it on). Who goes first in that queue
  is tested in `tests/test_orders_before_market_data.py`. Logging is off, so what the code would
  only have logged is seen only where a rule looks for it. Quotes are snapshot ticks at one
  fixed price an instrument (10.00 and 20.00): no spread, no stream, no 10197. Each is typed
  LIVE and has no age: a World reads a quote's age on the real clock, as ib_async stamps it
  (section 10, "What the third trunk changed"). And only
  *waiting* is virtual: every production timeout keeps its value, but the calendar and the
  lifecycle tracker's threads are real. `tests/execution_model/runtime.py` declares every
  replacement and what it could hide (`REPLACED`), and a test holds that list to what is
  really installed. One part of the service is switched off by the service's own setting:
  a World states `gateway_lost_after_s` as 0, so the trader's half of the gateway recovery
  assesses and writes nothing (it is not on the order path; with it on, every process of a
  world would start a thread and write a statement outside the world).
* **A pinned finding is a suppressed verdict.** The harness is green *with* the findings
  of section 10 pinned. Each is a place where the code leaves the specification; none of
  those has been signed off, and none has been tried against the paper gateway. (The ones a
  merged fix unit closed are no longer pinned: section 10 lists them last, each with the
  unit that closed it.) A
  tally (section 5) counts under `answered` what predicates answered for, **and that is not
  all of it**: the findings that are pinned by a record or held by a green test of their
  own are under `stood`, in tests that passed. In a whole run of tier 2 in four processes
  there are 2,956 verdicts under `answered` and 5,535 more standing in tests that passed,
  most of them these (section 10).
* **Six rows of the kill matrix are declared gaps.** One defect nothing sees (D2), and five
  the harness goes red on without naming the rule (R6, P2, P5, P5b, P13). Each says why in
  `tests/execution_model/seeds.py`.
* **529 branches of the placement functions are taken by no sequence.** Each has a line in
  `scripts/execution_reach_baseline.json` saying what it needs or why it is out of scope.
  A branch no sequence takes is a branch the model says nothing about, however green it is.
  168 of them wait for something that is not built (a storage fault, a kill point inside a
  call, a second caller, a broker read that is no number), and nothing can hold such a line
  to what it names. 397 of the 529 lines were written, or written again, when the ledger
  was taken again (100 on the first trunk, 118 on the trunk of `fast-batch-17`, 155 on the
  trunk of `fast-batch-26`, one with the units of 2026-12-16, and 23 with the
  pair of `protect`, 2026-12-29; none with unit W1, on
  whose tree every line was carried, and none when it was taken again with the unit's
  bound at three seconds), from reading
  the code, and have been tried against far less than the lines of the ledger before: every
  cell of the single-step product and of the chokepoint table, one symbol more after each
  sequence the ledger held (the first time and the third), and some seventy requests made by hand,
  where the lines of 2026-12-12 had some 65,000 sequences and requests tried against them.
  One of the first trunk's was found untrue after it was signed (it waited for a storage
  fault, and a request whose conId is a text takes its branch), and others may be: 36 of
  the lines that name a request rest on reading alone, 28 of them the third trunk's (one of
  those written again with the units of 2026-12-16), and
  `tests/test_execution_reach.py` lists them (they were 37 and 29: one said that no
  sequence was known, and five symbols of the catalogue take its branch). Twenty
  of the lines that were CARRIED, four the first time, twelve the second, three the
  third and one with the units of 2026-12-16, were untrue
  of the tree they were carried to. Seventeen were found by something that is played: a
  request that no longer did what was listed for it, a probe that no longer took its
  branch. Three nothing played could have named (one described what is done to an
  order another client placed, in a coordinator that no longer touches such an order; one
  said that a close refused while a setup is owed is refused for good, of a wrapper that
  remembers the refusal now; one named a contract that fails as what takes a clause, on a
  path whose contracts are asked guarded now and never get to it): a
  carried line is carried by the name of its decision, and a name can outlive what it
  named. And the ledger is of the ten functions: the decisions that were moved into
  kernels are not in it (section 1).
* **The soak samples.** Tier 3's walks see what they happen to draw.
* **The specification is code and can be wrong.** It was, in every prototype of this
  harness, several times. Its teeth tests and the kill matrix bound that risk; they do not
  remove it.

---

## 3. The pieces

```
 tests/invariants/execution_spec.py       THE SPECIFICATION. Standard library only. Human-owned.
                                          What a caller asked, what the socket received and the
                                          broker holds, what the caller was told  ->  verdicts
 ------------------------------------------------------------------------------------------------
 tests/execution_model/                   THE HARNESS. May change as often as the code under test.
   catalogue.py   every symbol, environment, start, family and scenario, once, by name
   explore.py     every sequence of a scenario; expected_counts.json is the record
   judge.py       the step protocol; a step is always run and always judged
   findings.py    pinned findings: exact predicates, counted, under recorded ceilings
   explored.py    what the exploration found beyond them
   observe.py     the only module that knows what a production object looks like
   bridge.py      production's trader.sdk.MMR (to-market, approve), run as its caller runs it
   world.py       boots by Trader.connect(), restarts by Trader.shutdown(), on files of its own
   runtime.py     everything a world replaces of the production process, as data
   vloop.py       virtual time: the clock is a number, and it only jumps
   wire.py        framing, and one order frame exactly as the socket carried it
   gateway.py     the simulated IB gateway, speaking ib_async's own protobuf frames
   seeds.py       the seeded defects of the kill matrix, as data
   tally.py       what a tier is, the recorder of a run, and when a run is evidence
```

What is real and what is replaced, and what each replacement could hide, is declared as
data in `tests/execution_model/runtime.py` (`REPLACED`). In short: everything above the
socket is production's, unmodified, booted by its own `Trader.connect()` and restarted by
its own `Trader.shutdown()`; the socket, the broker, the clock and the ZMQ sockets are the
harness's.

Nothing under `trader/` was changed to build any of this.

---

## 4. Running it

Every command uses this checkout's own interpreter (`.venv/bin/python`, made by
`uv sync --all-extras`). None of them calls docker or the `mmr` command.

**The operator's files.** Importing `trader` makes its configuration directory, copies the
bundled defaults into it where they are missing, and reads `logging.yaml` there. For a
deployed process that directory is `~/.config/mmr`. That is production's own import, and
every process that runs a test of this repository does it (no World of the model touches
either directory after that: a test holds it). Since BUG-452 a **test run** names a scratch
directory instead: `tests/conftest.py` sets `MMR_CONFIG_DIR` before the first `trader`
import, production honours the variable only under `MMR_PYTEST=1`, and a session that
leaves the real directory other than it found it fails. The processes of a **tier** run by
`scripts/run_execution_model.sh` are given a HOME of their own as well, `home/` in the
run's results directory, and their logs go to `logs/` there: a run of a tier reads and
writes nothing under your `~/.config/mmr` or `~/.local/share/mmr` (and, with the scratch
configuration directory, leaves that HOME empty). The other commands of the table (the
default suite, the kill matrix, the reach ledger) import `trader` under your HOME, as any
test run does. A script of the model's that is run outside pytest (a record that is taken
again, the reach ledger) is no test run: unless it is started with `MMR_PYTEST=1` and an
`MMR_CONFIG_DIR` of its own, or under another HOME, it makes and reads `~/.config/mmr` as
any import of `trader` does.

| What | Command | Cost (section 4.1) |
|---|---|---|
| Tier 1, and the harness's own tests | the default suite: `uv run python -m pytest tests/ --timeout=60 -q --ignore=tests/test_ibrx_async.py` | part of the suite |
| **Tier 2, with its tally: the gate** | `scripts/run_execution_model.sh` | 93 to 119 minutes of CPU; 20 to 75 minutes in four processes, by the load |
| The same, through pre-commit | `uv run pre-commit run execution-model-tier2 --hook-stage manual --all-files --verbose` | the same |
| Which process would run what | `scripts/run_execution_model.sh --plan` | none |
| A part of a tier | `scripts/run_execution_model.sh tier2 --only tests/test_execution_model.py -- -k out-of-a-long` | by what is asked |
| Tier 3 | `scripts/run_execution_model.sh tier3` | not measured in one run: see 4.1 |
| A tally, again | `scripts/run_execution_model.sh show TALLY.json` | none |
| **The kill matrix** | `scripts/run_execution_model.sh kill` (some rows: `scripts/run_execution_model.sh kill D6 JS9`; the rows, and nothing run: `scripts/run_execution_model.sh kill --list`) | an hour and a half, four runs at a time |
| The reach ledger | `./.venv/bin/python scripts/execution_reach.py check` | 24 minutes, four processes |

`scripts/run_execution_model.sh` ends with **0** when the run is green, **1** when it is
red, and **2** when the run is evidence of nothing or could not be started as asked
(section 5 says what each means). **1 is the status of a run that is evidence and is red,
and of nothing else**: the command ends with it only after a tally was written that says
so, and the status it ends with is read back off that tally. Whatever goes wrong in the
command itself (a results directory that is a file, a tally that cannot be written where
it was asked for, a program that is not there) ends with 2 and says what; before this
was so, a failed `mkdir` ended a run with 1, and a tally that could not be copied ended a
GREEN run with 1. Interrupted (SIGINT, SIGTERM, SIGHUP), it stops its processes and ends
with **130**: there is no verdict. It writes no tally then, unless it was already writing
one: that tally is the run's, the command says that it was not read to you, and it ends
with 130 all the same. `--shards N` runs it in fewer processes (one to four, and
no more: the machine is shared), `--results DIR` and `--tally FILE` say where the run is
written, and `--hash-seed N` gives the processes other hash seeds than 1 to 4. `--help`
lists all of it.

**Nothing ends a run but its tests ending, or you.** Every test is bounded (900 s, by
pytest's own timeout); the run as a whole has no deadline, unlike the kill matrix's
(`--budget-minutes`). A run that has taken twice what the table below says is one to
look at. One way of ending it without meaning to is to pipe it into something that stops
reading, as `| head` does: the next line the command prints is then a write that fails,
and it stops its processes and ends with 2, as for any command of its own that fails.
`| tee FILE` reads to the end.

**Through pre-commit, `--all-files` is part of the command.** Without it pre-commit first
sets aside every unstaged change to a tracked file (a patch in its cache), runs the hook on
what is committed and staged, and puts the patch back when the hook has ended: for the
length of the run the tree on disk is not the one you were editing, and an edit made
meanwhile that the patch does not apply over is discarded to put it back. With it nothing
is set aside, and the run is of the tree as it stands, exactly as the direct command's is.
The hook also says `always_run`: without that, pre-commit skipped it wherever no file was
staged, which is a clean tree, the state before a push. It printed `(no files to
check)Skipped`, ended with 0, and never called the command.

**When to run what.** The default suite on every change. Tier 2 before pushing a change to
the order path (`trader/trading/trading_runtime.py`, `executioner.py`, `trader/sdk.py`, the
RPC handlers), to the harness, or to the specification. The kill matrix on any change to
the harness or the specification: a harness that has not been seen to fail since it was
changed has shown nothing. The reach ledger when the order path or a family's alphabet
changes. **Nothing runs any of them on a schedule.** Tier 2, tier 3 and the kill matrix are
meant to run nightly as well; where that is wired is the owner's decision (below), and
until it is made they run when somebody types the command.

**Why tier 2 is a manual-stage hook and not a push hook.** It costs too much to run on a
commit. And the push hook this repository installs is its own
(`scripts/install_git_hooks.py` writes the credential guard), not pre-commit's
dispatcher, so a hook of pre-commit's `pre-push` stage would never run and would look as
if it gated a push. Where tier 2 runs automatically (a nightly job) is the owner's decision
and is not wired by anything here.

**What tier 2 runs.** The five files that tier 1 is made of, under
`MMR_EXEC_MODEL_TIER=2`: the pinned sequences (`tests/invariants/test_execution_path.py`),
the single-step product (`tests/test_execution_model_table.py`), the chokepoint table
(`tests/invariants/test_execution_chokepoint_table.py`), the exploration
(`tests/test_execution_model.py`) and the SDK bridge
(`tests/test_execution_model_bridge.py`). They are the same five the kill matrix runs
against every seed. Tier 3 runs the soak's file (`tests/test_execution_model_soak.py`) as
well. A file whose items the catalogue shares out is given to every process
with `MMR_EXEC_MODEL_SHARD=i/n`; any other is given to one. **The harness's own tests** (the
specification's, the loop's, the gateway's, the world's, the judge's, the reach ledger's,
the kill matrix's wiring, the tally's) **are the default suite's and are not run by this
command.** A green tier 2 beside a red default suite is not a green model.

**What the command does before it runs anything.** It collects the tier whole, in one
process with no shard, and asks whether that collection is one a run can be held to. Where
it is not (a file that was skipped while it was collected, a file of the tier that comes to
no test, another tree's code), **no process is started**: the tally of that run is written
all the same, says why first and once that nothing was run, and the command ends with 2. A
tier that is evidence of nothing as it is collected is not run for an hour to be told so.

### 4.1 What it costs

Measured 2026-12-12 and 2026-12-13, again on 2026-12-15 and 2026-12-16 on the trunk, and on
2026-12-18 and 2026-12-19 with unit W1 on the tree, on the
development machine (sixteen cores, shared, never idle). CPU seconds are the figures to compare; elapsed ones depend on who else is
running.

<!-- COST: measured -->
| Run | Processes | Wall clock | CPU |
|---|---|---|---|
| Tier 2, whole, through `scripts/run_execution_model.sh` | 4 | 20 to 75 minutes each | 93 to 119 minutes between them |
<!-- /COST -->

Those are the whole runs that were measured. The CPU moves by a few minutes between them,
and is the more the busier the machine; the wall clock is what else the machine was
doing:

| Whole run of tier 2 | Load average | Wall clock, each process | CPU between them |
|---|---|---|---|
| the first | 30 to 45 | 32 to 34 minutes | 108 minutes |
| the second (as its review reports it: its tally was not kept) | not recorded | 41 to 47 minutes | not recorded |
| the review's | 40 to 60 | 41 to 44 minutes | 112 minutes |
| the fourth, with the processes under a HOME of their own | 31 to 73 | 47 to 49 minutes | 112 minutes |
| the second review's, through pre-commit as the table above gives the command | 60 to 100 | 73 to 75 minutes | 116 minutes |
| the sixth, on the commit that answers that review (the load is the one-minute average, read every minute) | 34 to 164 | 72 to 74 minutes | 119 minutes |
| the seventh, on the trunk with the fix units merged (669 tests; the load read every minute) | 17 to 59 | 30 to 34 minutes | 107 minutes |
| the eighth, the same tree three commits on (the seeds of the kill matrix and this manual: nothing a tier runs) | 24 to 61 | 37 to 40 minutes | 112 minutes |
| the ninth, on the trunk with the two sequences that are pinned against BUG-69 and the reach ledger taken again (671 tests) | 13 to 73 | 27 to 30 minutes | 106 minutes |
| the tenth, on the trunk of `fast-batch-17`, with every record taken again there (671 tests) | 31 to 75 | 46 to 48 minutes | 111 minutes |
| the eleventh, the same tree 6 commits on (the reach ledger taken again and its tests, the tally's test of the hook, this manual and its tests: nothing a tier runs) | 11 to 88 | 25 to 26 minutes | 102 minutes |
| the twelfth, the same tree 5 commits on, after the review of the account of that trunk (two findings pinned in the reach ledger's file, this manual and its tests: nothing a tier runs) | 10 to 25 | 20 to 22 minutes | 95 minutes |
| the thirteenth, on the final trunk, `fast-batch-26`, with every record of a tier taken again there (668 tests; a second gate, a part of the kill matrix and three sweeps were running beside it) | 33 to 61 | 36 to 37 minutes | 108 minutes |
| the fourteenth, the same tree 6 commits on (the kill matrix's seeds, the judge's and the soak's records, the reach file's pin of FN-AO, and the file:line anchors of the registers and the pins: reason strings in files a tier runs, and no test) | 12 to 67 | 30 to 31 minutes | 104 minutes |
| the sixteenth, on the published tree with three units of the owner's answers of 2026-12-16 on it as they were built (W4, W2, W3; 668 tests; in a copy of that tree, on a machine that four other jobs were using) | 16 to 78 | 34 to 38 minutes | 107 minutes |
| the seventeenth, the same three units with the six commits that their reviews added (668 tests; in a copy of the tree at the commit, on a machine that other gates and the whole suite were using) | 14 to 74 | 37 to 39 minutes | 104 minutes |
| the eighteenth, on the published tree with unit W1 on it as it was revised to the owner's answers of 2026-12-18 (668 tests; on a machine that the reviews of that unit were using) | 16 to 80 | 39 to 42 minutes | 100 minutes |
| the nineteenth, the same unit with the six commits that its review added and the reach ledger taken again (668 tests; on a machine that the unit's independent confirmation was using) | 17 to 86 | 35 to 37 minutes | 100 minutes |
| the twentieth, the same tree with the fixture of `tests/conftest.py` that opens the unit's per-order notes before every test, and with what the review of the model's adaptation asked for (668 tests; on a machine that the repository's whole suite and the model's own files at the default tier were using) | 11 to 52 | 27 to 29 minutes | 96 minutes |
| the twenty-first, with the unit's bound at three seconds and the model brought onto it: every clock that is the bound played again, two records and the reach ledger taken again, seven sequences staged (668 tests; nothing else of this work running beside it; the load is the one-minute average, read every minute) | 14 to 40 | 23 to 24 minutes | 93 minutes |
**Plan for an hour, and for an hour and a quarter on a busy machine; not for half an
hour**, which is what the five shortest runs took, four of them on a trunk, when the machine
was doing least (the shortest of them twenty minutes, at a load of 10 to 25; the
twenty-first, at a load of 14 to 40, took 23 to 24 minutes and the least CPU of any whole
run, 93 minutes). A run is 665 tests (the same five files are 507 tests in tier 1, as the default
suite runs them). It was 668 and 510 until 2026-12-22, when a trailing stop that states no
trail stopped being set aside for finding FN-Y (the two tests that held each of its two
forms to the finding, one of them a strict pin, went, and one ordinary test of the refusal
came: section 10); and 671 and 513 until the final trunk, where the positive and the
near-misses of FN-AD's conversion of an entry went with what D61 closed and FN-AE gained two
near-misses with D36 (section 10); and 669 and 511 until the two sequences that are pinned against BUG-69
were added, and on the trunk, as 669 tests, it was 221,210 judgments in 20,420 worlds with
55,214 order frames on the wire. (The six runs before the fix units were merged were of 690 tests:
221,264 to 221,274 judgments in 20,410 to 20,412 worlds with 55,513 to 55,516 frames. A
test that measures a cost repeats itself on a loaded machine, so the totals move by a
handful between runs of one tree and by nothing else.) Every one of those six runs whose
tally was kept (all but the second) has the same digest, from the first to the last, under
other hash seeds and another HOME; and what was *said* (the counts under `answered`,
`over` and `stood`, and so the second digest: section 5) was the same in every one of
them. The runs on the trunk are of another tree: their digest is another, as it has to
be. The first two of them (the seventh and the eighth of the table) are of the same 669
tests, and both digests are the same in both; the second judged 221,160 steps in 20,410
worlds with 55,194 frames.
**The ninth was the run of the model as it stood on that trunk**: 671 tests, 613 passed and 58 failed as
they are pinned to, none red; 221,168 judgments in 20,411 worlds with 55,192 frames. Its
digest is another than the eighth's, as it has to be with two tests more. What was said
differs by those two tests and by nothing else: 108 verdicts stood in tests that failed as
pinned, where 106 had (the two lines pinned against BUG-69), and `answered`, `over` and
what stood in tests that passed are the eighth's to the count, finding by finding and file
by file. It ran on the commit before the one that put this paragraph here, with nothing
uncommitted; the two differ in this manual, and in the range of the cost as the runner's
head and the hook's comment quote it. Of
the tests' own elapsed time,
added up over the four processes, the exploration is 96 to 231 minutes (64 to 90 on the
trunk), the single-step product 27 to 61 (41 to 54), the chokepoint table 8 to 15 (5 to
9), and the pinned sequences and the SDK bridge under a minute each.

**The tenth and the eleventh are the runs of the model as it stands, on the trunk of
`fast-batch-17`**: 671 tests, 613 passed and 58 failed as they are pinned to, none red; 221,183 judgments
in 20,414 worlds with 55,198 frames in the tenth, and 221,168 in 20,411 with 55,192 in the
eleventh. **Both digests of both are the ninth's**, though the tree under them is 300
commits of production code further on: the same 671 tests ended the same way, and what
was said (`answered`, `over`, `stood`) is the same to the count, finding by finding and
file by file. That is what "only the digests of the records moved" comes to in a tally:
over the tier no finding answers for one verdict more or fewer, and nothing more stands
in any file. (The first run on the merged tree, before anything was adapted, was RED: 202
of the 671 tests failed, each held to a record that was no longer its record, and no new
verdict stood in any; section 10, "What the second trunk changed", says what the records
were taken again over.) The tenth ran on the commit that re-anchored the registers
(`08d5cbc5`), the eleventh on `55e0915f`; the commits after it are the kill matrix's
seed J9, made where the coordinator reads now, and this paragraph with the range of the
cost as the runner's head and the hook's comment quote it. **The twelfth is the run after
the review of that account**, on `a4986f5b`: 671 tests, 613 passed and 58 failed as they
are pinned to, none red; 221,168 judgments in 20,411 worlds with 55,192 frames; **both
digests are the ninth's again**, and `answered`, `over` and `stood` are the eleventh's to
the count. It had to be so: what the review asked for is pinned in the reach ledger's
file, which no tier runs, and no record, no rule and no file a tier runs was changed. The
commits after it are the extent of the finding against D41 (the same file), this manual
and its tests, and the range of the cost where the runner's head and the hook's comment
quote it. **The thirteenth and the fourteenth are the runs of the model as it stands, on the
final trunk, `fast-batch-26`**: 668 tests, 611 passed and 57 failed as they are pinned to,
none red, no fault; 221,176 judgments in 20,412 worlds with 55,230 frames. Both digests are
others than the twelfth's, as they have to be: three tests fewer (FN-AD's conversion of an
entry went, FN-AE has two near-misses more), 38 order frames more (most of them exits that
are put back),
`answered` 2,975 where it was 2,976 (FN-AD answers for one verdict fewer, and every other
finding for what it did, to the count), 5,535 verdicts in tests that passed where there
were 5,539, and 110 in tests that failed as pinned where there were 108 (the two pins
against BUG-69 are judged in two worlds each: one line more apiece). The thirteenth ran on
`7ec7b609`, with nothing uncommitted: the commit at which every record a tier runs had
been taken again on this trunk. **The fourteenth ran on `9b47b8c6`, six commits on, where everything a tier
runs is as it ships** (the commits between are the kill matrix's seeds, two records no tier
runs, and the file:line anchors, which are reason strings): 668 tests, 611 passed and 57
failed as pinned, none red, no fault; 221,206 judgments in 20,418 worlds with 55,242 frames;
**both digests are the thirteenth's**, and `answered`, `over` and `stood` are its to the
count. The commits after it are the pins of four rows of the kill matrix, this manual and
its tests. **The fifteenth is the run of the revision that answers the review of this
pass**, on `42a1c0e7`, with nothing uncommitted: after row P6 of the kill matrix was
declared again and FN-AE was held to the approve path, which is the one change of the
revision in a file that a tier is judged with. 668 tests, 611 passed and 57 failed as
pinned, none red, no fault; 221,176 judgments in 20,412 worlds with 55,230 frames;
**both digests are the thirteenth's**, and `answered`, `over` and `stood` are its to the
count. So holding FN-AE to the approve path moved nothing that a tier plays (it answers
for one verdict in tier 2, on the approve path). The commits after `42a1c0e7` are the pins
of the two reviews in the reach ledger's file, a comment in the soak's file, this manual
and its tests, and the merge of the reach ledger: no file that a tier runs or is judged
with. (The counts of judgments, worlds and frames are not a function of the tree: the
thirteenth's and the fourteenth's differ only in `tests/test_execution_model_bridge.py`,
whose real-time test retries under load, and neither digest carries them. The review of
this pass measured that; the difference between those two runs is not the six commits
between them.) (The first run on the merged
tree, before anything was adapted, was RED in 266 of 671 tests: the simulated gateway did
not type a quote, and every opening was refused. Section 10, "What the third trunk
changed".) **A tally that is the same to
both digests is not a model that saw nothing**: what this trunk made worse is in a world
no tier has (found by the reach ledger, and in its other direction by a review of that
pin) and in sequences that only tier 3 explores (found by a review of their records):
section 10.

**The twenty-first is the run of the model as it stands**: on `46e531cc`, with nothing
uncommitted, the commit at which everything that a tier runs or is judged with had been
brought onto the unit's bound of three seconds (the owner's decision of 2026-12-19:
section 10, "The bound of three seconds"). Of everything that a tier runs or is judged
with, what differs from the tree of the twentieth run is this: production's one constant,
with the comments around it and a docstring of the unit's kernel; the record of the
exploration, in the digests of the two scenarios against the broker that holds its
position report; the one clock of the SDK bridge's helper that is staged against that
broker; and words that no test reads (a comment over the exploration's pinned totals, a
docstring of the simulated gateway and its list of unmeasured behaviour, the last two
partly in the tree with the unit at two seconds as it was published already). 668 tests,
611 passed and 57 failed as they are pinned to, none red, no fault; 221,176 judgments in
20,412 worlds with 55,233 frames.
**Both of its digests are the twentieth's**, the two of unit W1: the same 668 tests ended
the same way, and what was said in them is the same, finding by finding and file by file
(`answered` 2,956, of which FN-A 523; `over` FN-K 16; 5,535 verdicts stood in tests that
passed and 110 in tests that failed as pinned). A bound that is a second longer changes
WHEN a step is judged, and nothing that a tally counts: the clock is in the digests of the
scenarios, each of which its own test holds to the record, and two of those were taken
again. The commits after the one it ran on are one staged sequence with its pin in the
reach ledger's file (the direct door's deadline: section 10), the range of the cost where
the runner's head and the hook's comment quote it (comments, and no command), words (a
docstring of the simulated gateway and a comment of the reach ledger's file, on what was
measured on 2026-12-19; in that file also the comment and the docstring of the seven
sequences staged against a report 2.5 s late, on what the bound at two seconds did with
each, and the reason, the docstring and the comments of the deadline's pin, after the
owner's answer on it), this manual and its test, and, outside the model, the
repository's other documents and two tests of the unit's own file
(`tests/test_order_waits_for_the_position_picture.py`: a stop and a close asked right
after a sale that is reported between the two bounds): no test that a tier runs, no file
that it is judged with, and of the simulated gateway a docstring alone.

**The twentieth was the run of the model with the unit's bound at two seconds**: on the
head of the branch that carried unit W1, `f9432bed`, with nothing uncommitted. Of everything that a tier runs or is
judged with, one file differs from the tree of the nineteenth run: `tests/conftest.py`,
which since `959a4e11` opens the unit's three per-order notes about the position picture
before EVERY test, as a request's handler does (a test process is one thread, and a note
that one test left was read by the next). Every test of the model runs under that
fixture, and no run of the gate before this one was of a tree that has it. 668 tests, 611
passed and 57 failed as pinned, none red, no fault; 221,191 judgments in 20,415 worlds with
55,236 frames. **Both of its digests are the eighteenth's and the nineteenth's**: the same
668 tests ended the same way, and what was said in them is the same, finding by finding
and file by file (`answered` 2,956, of which FN-A 523; `over` FN-K 16; 5,535 verdicts
stood in tests that passed and 110 in tests that failed as pinned). The fixture changes
nothing that a tier plays. (Its judgments and its worlds are the nineteenth's to the
count, and it put three order frames fewer on the wire, all of them in
`tests/test_execution_model_bridge.py`, whose real-time test repeats itself under load:
those counts are not a function of the tree, and neither digest carries them.) Two
commits follow the one it ran on: the first changes a quotation in this manual, a comment
in the reach ledger's file and the manual's test, and the second put this paragraph here,
in this manual and its test. The other commits since the nineteenth run are documents,
the unit's own tests, and what the review of the model's adaptation asked for (this
manual, its test and the reach ledger's file): no file that a tier runs or is judged
with.

**The nineteenth was the run on the final tree of unit W1, before the review of the
model's adaptation**: with the six commits that the unit's review added (section 10,
"What unit W1 changed"),
on `092b83e2`, the commit at which the reach ledger had been taken again there, with
nothing uncommitted: 668 tests, 611 passed and 57 failed as pinned, none red, no fault;
221,191 judgments in 20,415 worlds with 55,239 frames.
**Both of its digests are the eighteenth's**: the same 668 tests ended the same way, and what
was said in them is the same, finding by finding and file by file (`answered` 2,956, of
which FN-A 523; `over` FN-K 16; 5,535 verdicts stood in tests that passed and 110 in tests
that failed as pinned). The review's commits changed nothing that a tier plays. (Five
judgments, one world and two frames fewer than the eighteenth, all of them in
`tests/test_execution_model_bridge.py`, whose real-time test retries under load: those
counts are not a function of the tree, and neither digest carries them.) The commits
after it in that pass are this manual, its test and one comment in the reach ledger's
file: no file that a tier runs or is judged with. (What came after the pass, a fixture of
`tests/conftest.py` among it, is in the tree of the twentieth run, above.)

**The eighteenth was the run with unit W1 on the tree as it was revised, before its
review**: with unit W1 on the published
tree, as the unit was revised to the owner's answers of 2026-12-18 (section 10, "What unit
W1 changed"), on the commit at which every record that a tier runs had been taken again
there, with nothing uncommitted: 668 tests, 611 passed and 57 failed as pinned, none red,
no fault; 221,196 judgments in 20,416 worlds with 55,241 frames. **Its first digest is the
published tree's**, the digest of the thirteenth to the seventeenth run: the same 668
tests ended the same way. **Its second is another**, as the record says it must be:
`answered` is 2,956 where it was 2,975, all of it FN-A, which answers for 523 verdicts
where it answered for 542 (the 19 of the lag family against the broker whose position
report is half a second late, where an order now waits for the report); `over` (FN-K 16)
and what stood (5,535 verdicts in tests that passed, 110 in tests that failed as pinned)
are the published tree's, finding by finding and file by file. The commits after it are
two exact tests in the reach ledger's file, this manual and its test: no file that a tier
runs or is judged with.

**The seventeenth was the run of the model as it stood on the published tree**: on the tree with three units of
2026-12-16 (W4, W2 and W3, which build the owner's answers D, B and C of that day) and the
six commits that the reviews of W2 and W4 added to them (section 10, "What the units of
2026-12-16 changed"), on `11eb8b5d`, with nothing uncommitted: 668 tests, 611 passed and 57
failed as pinned, none red, no fault; 221,176 judgments in 20,412 worlds with 55,230 frames;
**both digests are the published tree's** (the thirteenth's, the fourteenth's and the
fifteenth's), and `answered`, `over` and `stood` are theirs to the count, finding by finding
and file by file (its tally was set beside the sixteenth's, field by field). It ran in a
copy of the tree at that commit, because the tree itself was being written in meanwhile
(this manual and its test, which no tier runs). The commits after it are a note at the
head of the reach ledger's file, and this manual and its tests: no file that a tier runs
or is judged with.

**The sixteenth was the run with those three units as they were built**, before the six
commits of their reviews: the same 668 tests, 611 passed and 57 failed as pinned, none red,
no fault; 221,181 judgments in 20,413 worlds with 55,232 frames; both digests the published
tree's (two tallies of whole runs on the published tree were kept, and that one was set
beside them field by field). It ran in a copy of the tree as it then was, with nothing
uncommitted: the three units as built, and the model's commits to that point (the
file:line anchors, FN-E's pins re-worded, and the test of what a put-back says). That tree
is not a commit of this history: the reviews' six commits came under the model's, which
were applied again on top of them (`84162e6e` to `ba1a274f`), so the commit that run names
in its tally is not quoted here.

**The harness's own tests on the trunk** (they are the default suite's, and no tier runs
them: the sixteen files of the specification, the loop, the gateway, the world, the judge,
the pinned sequences, the product and the chokepoint table, the exploration, the SDK
bridge, the soak, the reach ledger, the kill matrix's wiring, the tally, the guard's rules
for a judge, and this manual's), at the default tier on the same commit as the ninth run:
2,375 tests, 2,302 passed and 73 failed as they are pinned to, none red. The reach
ledger's file is among them (210 passed, 5 pinned): it was the one red file of the model
on the trunk (148 failures) until the ledger was taken again. The soak's file at tier 3,
which plays every walk of the fixed seed, was run one commit before that one (a commit of
this manual alone): 174 passed, 10 pinned. **On the trunk of `fast-batch-17`**, on the
eleventh run's commit: 2,385 tests, 2,314 passed and 71 failed as they are pinned to, none
red. The reach ledger's file is 218 passed and 4 pinned there (it was red in 147 tests
until the ledger was taken again; two of its pins went with BUG-246, and one came, against
D41). The soak's file at tier 3 was run on the commit that took its record again
(`3d4ea1dd`; nothing it reads has changed since): 171 passed, 9 pinned. **After the review
of that account**, on the commit before the one that put this sentence here (`95abfc3d`):
2,415 tests, 2,335 passed and 80 failed as they are pinned to, none red. The thirty more
are the reach ledger's file's (239 passed, 13 pinned): the exit D41 cuts, the seven
sequences of the extent of that finding with a strict xfail each, and what BUG-182 tells
the caller of an exit that asks again. **With the units of 2026-12-16 on the tree**, as
they were built: 2,463 tests, 2,376 passed and 87 failed as they are
pinned to, none red. They were 2,458 before that pass. Four of the five more are the reach
ledger's file's (278 passed, 21 pinned): what a put-back says of a stop whose cancellation
had been asked for, on three doors, and the one line of the ledger that was written again,
held to a contract that really fails. The fifth is this manual's. **And on the final tree**, with the six
commits of the units' reviews and the ledger taken again, on `371c63a2` with nothing
uncommitted (the commit before the one that put this sentence here, which changes this
manual and its test): the same 2,463 tests, 2,376 passed and 87 failed as they are pinned
to, none red. The last pass added no test. **With unit W1 on the tree**, as it was revised
to the owner's answers of 2026-12-18, when the gate's run and the matrix's had ended:
2,506 tests, 2,414 passed, 88 failed as they are pinned to, and FOUR RED, all of them the
reach ledger's and red on purpose until the ledger is taken on the final tree (section 10,
"What unit W1 changed"). Forty-one of the forty-three more are the reach ledger's file's
(314 passed, 22 pinned and the four): the sequences that are held on both sides of the
unit's bound, what the revision closed, the gateway's measured message order, and what is
judged on the true position; one is the gateway's and one this manual's. (The sixteen
files were run in three processes, and the reach ledger's file once more, alone, after
its last three tests were added. One test that measures what a World costs failed beside
the other processes and passed alone: it is counted as it ended alone.) **And on the
final tree of the unit**, with the six commits of its review, the sequences staged for
what the review changed and the ledger taken again, with nothing uncommitted (on the
commit that put this sentence here: the one the gate ran on, `092b83e2`, and after it one
comment, this manual and its test): 2,532 tests, 2,440 passed and 92 failed
as they are pinned to, none red. The twenty-six more are the reach ledger's file's
(340 passed, 26 pinned): own fills that went opposite ways inside the unit's bound, on four
brokers, and an order that a new connection is given as completed (22 ordinary tests, and
4 strict pins of what remains where neither position report comes); and the four tests of
the ledger that were red pass. **And after the review of the model's adaptation**, on
`f9432bed` with nothing uncommitted (two commits before the one that put this sentence
here; they change this manual and its test, and the first of them a comment in the reach
ledger's file, which was run again after it): 2,548 tests, 2,456 passed and 92 failed as
they are pinned to, none red. The sixteen more are the reach ledger's file's (356 passed,
26 pinned): four rows of the unit's third state, where the positions of a connection
stay unread, and six sequences, each against two brokers, of requests that are judged on
the true position. (The sixteen files in three processes, two at a time, beside the
gate's four.) **With the unit's bound at three seconds**, before anything was adapted, on
the commit that raised it and its tests (`d3764c45`): the same 2,548 tests, 2,430 passed,
92 failed as they are pinned to, and 26 RED, every one at a clock or at the literal of the
bound (section 10, "The bound of three seconds"). **And as the model stands**, with
nothing uncommitted (on the commit that put this sentence here): 2,559 tests, 2,466 passed
and 93 failed as they are pinned to, none red. The eleven more are the reach ledger's
file's (366 passed, 27 pinned): seven sequences against a broker whose position report is
2.5 s behind its fill, between the old bound and the new one, and the test of that broker;
and one sequence in which everything a direct order waits for is slow at once, held on
either side of the direct door's deadline, with its strict pin. (The sixteen files in
three processes.)

The design sized tier 2 at six to ten thousand sequences and three to five minutes in four
shards. It is sixteen thousand sequences and ten to fifteen times that, for reasons the files that
measured them give (`tests/test_execution_model.py`, "COST"; `tests/test_execution_model_table.py`).
That is why it is no gate of a commit. Tier 3 adds about 45 minutes of CPU of exploration
and the soak's walks (two to five minutes); the kill matrix is 81 rows (71 kills, 6
declared gaps and 4 controls) and 91 runs. On the trunk the whole matrix took 163 minutes
with four runs at a time, at a load of 30 to 100 (2026-12-15): every row was what it is
declared to be but one, S11, whose seed had been re-anchored in a function the risk gate
reads as well; made at the chokepoint's own rule, it is killed. It was run whole a second
time that day, with S11 made there and the two sequences that are pinned against BUG-69
among the 513 tests of tier 1 that every seed is run against: 115 minutes with four runs
at a time, at a load of 22 to 83, and **every one of the 81 rows was what it is declared
to be** (71 killed; the six declared gaps as they are declared, five red with the rule
unnamed and one that nothing sees; the 4 controls quiet). It ran on a copy of the tree as it was eight commits before the one that put this
sentence here; none of the seven between them touches a file a run of the matrix reads
(they are the reach ledger and its tests, the soak, and this manual and its tests).

**On the trunk of `fast-batch-17` the whole matrix found a row that was no longer what it
is declared to be, and nothing else would have.** Four seeds had lost their anchors to
that trunk's units and were refused by the matrix until each was made where its line is
now (J1, P9, P7 and the control N1: `ALIASES` says what differs). Then the whole matrix
was run, on a copy of the tree as it was at `08d5cbc5`: 91 minutes with four runs at a
time, at a load of 10 to 75. Eighty rows were what they are declared to be (70 killed, the
six gaps, the four controls). **J9 was NOT KILLED**, with every test it is held in green
on the seeded tree: its edit takes the conId clause out of the filter of
`Trader.working_trades`, which the reduction coordinator read until D37 and no longer
does (it reads `Trader.every_working_order`, one row an order; `working_trades` keeps the
same lines for its other readers). The seed still applied, to the letter, so no test of
the wiring could notice. Made in the reader the coordinator asks, it is killed as it was
declared (I8 `unneeded` first, in 4 of 4 tests of tier 1 and in its scenario of tier 2;
the unmodified control quiet). The matrix was not run whole again after that: the row
was run alone, as its pin asks. **A seed that still applies is not a seed that still
re-breaks what it names; only a run of the matrix says which.**

**The reach ledger's check on the trunk** (`scripts/execution_reach.py check`: the whole
of tier 2 measured again, branch by branch, and each of the ledger's 38 probes played) took
69 minutes in two processes that afternoon, at a load of 25 to 75, and ended with "tier 2
of the exploration is its ledger, and each of the ledger's 38 probes takes its branch":
431 of 750, to the digest. The 24 minutes of the table of commands are four processes on
the machine as it was on 2026-12-12. **On the trunk of `fast-batch-17` `check` was not
run.** The ledger there is what `record` wrote that evening from a whole measurement of
tier 2 on the merged tree (496 of 912; some forty minutes in two and then four processes,
at a load of 40 to 70), and `static` and `probes` hold of it (44 probes, each takes its
branch): `check` would have measured the same tier on the same tree a second time. **On the
trunk of `fast-batch-26` `check` holds, of ONE measurement.** `record` took the ledger on
2026-12-16 from the sixty jobs' measurements of tier 2 that had been made on that tree and
kept (`--work`; the tree was the same to the byte but for this document, and the script
says so before it uses them), and `check`, asked with the same directory, used them again:
"tier 2 of the exploration is its ledger, and each of the ledger's 54 probes takes its
branch", 583 of 1,104, to the digest. Tier 2 was not measured a second time for it. (The
ledger has 55 probes since: a line that rested on reading alone was given the sequence
that takes its branch, the same day, and `probes` plays it. For it `check` was asked
again on the in-memory event table only (`--events memory`, the quick look: a whole
measurement of tier 2 on that table, which comes to the ledger branch for branch and
count for count, to the same digest, and plays the 55). The DuckDB measurement was not
taken again: the kept one is of another tree, and the branch was on record as not
reached, and is.) **With unit W1 on the tree `check` was not run.** The ledger there is
what `record` wrote on 2026-12-18 from a whole measurement of tier 2 on the unit's final
tree (23 minutes in four processes, at a load of 33 to 73: 583 of 1,104, with one
scenario's counts another: section 10, "What unit W1 changed"), and `static` and `probes`
hold of it (55 probes). **With the unit's bound at three seconds `record` was run once
more** (2026-12-19), because two digests of the exploration that the ledger is of had
been taken again: 21 minutes in four processes, at a load of 26 to 30 (read twice), each
of the 121 scenarios held to its record on production's own event table. It came to 583
of 1,104 and to the reach digest that was on file, and the one line of the file that
differs is the digest of the exploration (section 10, "The bound of three seconds");
`static` and `probes` hold of it (55 probes), and `check` was not run when it was taken
(one run of it afterwards, which held, is reported in the record: the same part of
section 10, "Run afterwards").

---

## 5. The tally

`scripts/run_execution_model.sh` writes `tally.json` into the run's results directory (a
new directory under `$TMPDIR/mmr-execution-model` unless `--results` names one; never inside
the tree) and prints it. `--tally FILE` writes it somewhere else as well.

The first line is the verdict on the run:

```
execution model, tier 2, in 4 process(es): GREEN
```

* **GREEN** (status 0): the run is evidence, and every test passed or failed exactly as it
  is pinned to (`passed`, `xfailed`).
* **RED** (status 1): the run is evidence, and at least one test did not end green. Each is
  named, with the first verdict that stood in it.
* **EVIDENCE OF NOTHING** (status 2): the run cannot be held to what was asked for. The
  tally says why first. Do not read anything else in it.

Those three are what a tally says, and the command ends with what the tally it wrote says,
read back off the file. It ends with 2 as well where it could not write a tally, could not
write it where it was asked to, or a command of its own failed; and with 130 where it was
interrupted (there is no tally then, unless it was interrupted while it was writing one).
It ends with 1 for a red tally and for nothing else.

**How a test ended is the tally's own reading, and it is stricter than pytest's**, because
this is where "a test that cannot run must fail, not skip" is enforced for the gate. Green
is `passed` (the call ran to its end and nothing around it went wrong) and `xfailed` (the
call *ran* and *failed* as a mark expects). Everything else is red: `failed`; `error` (a
setup or a teardown failed, whatever the call did); `xpassed` (a pass where a mark that is
not strict expects a failure); and `skipped`, which is every test pytest did not run to its
end, whatever pytest calls it: a skip by mark, by condition, from a fixture or from the
test, a test marked `xfail(run=False)`, a test that stops itself with `pytest.xfail(...)`.
pytest ends with status 0 on a run of those; the tally of the same run is red.

What makes a run evidence (each is checked; `tests/execution_model/tally.py` is the
definition and `tests/test_execution_model_tally.py` holds it, one case each):

* the tier was collected whole, in one process with no shard, before anything ran;
* nothing was skipped while it was collected (a file with a `pytest.skip` or an
  `importorskip` at its top has no test for anybody to run, or to miss; pytest counts one
  skip and ends with 0), and in the whole of a tier every file of it comes to some test.
  (These two, and whose code it was, are known when the tier has been collected: where
  one fails, no process is started);
* every process that was given files wrote its part, in the tier and the shard it was
  started as, and the part ends: pytest ran its tests to their end;
* in every process the harness's catalogue made of that tier the tier that was asked for,
  and every process played it on the event table the whole collection was made on (the
  tally's `events`: the table kept in memory for tier 1, DuckDB above it). The tier a
  process is *started* in is a variable of its environment; this is what the harness made
  of it;
* every process ran every test it collected, and the recorder had no fault;
* the readings of a process agree: pytest ended with 1 exactly where the recorder wrote
  down a test that failed or errored, and the process itself ended with the status pytest
  had when its tests were over (the command writes that down as `shard-N.status`).
  Something that fails a run after its tests, as this repository's conftest does when a
  test reached a container runtime, is no test's failure, and such a run is not green;
* between them the processes ran every test of the whole collection and no other: a test of
  a file that one process was given, once, there; a test of a file every process was
  given, in every process or in exactly one (the catalogue's partition);
* `trader` and the harness were imported from this tree;
* in the whole of a tier, some judge judged something.

The rest of it:

| Field | What it is |
|---|---|
| `tests` | how many were collected and run, and how they ended |
| `judged` | the judgments, by kind of step (a caller action, a broker event, a wait, a restart, a cell of the chokepoint table), the worlds they were made in, and the order frames on the wire |
| `answered` | finding id -> the verdicts that pinned finding answered for **by a predicate**. Suppressed by the harness: every one was produced by the strict specification first, matched by an exact predicate, and counted against a ceiling. **It is not everything a green run suppresses**: see `stood` |
| `over` | finding id -> verdicts that have a finding's shape and are beyond its ceiling. They stand. **Not empty in a green run of a whole tier**: see below |
| `stood` | rule/clause -> the verdicts no predicate answered for, each as often as it was said, **by how the test they were said in ended** |
| `stood_in` | how the test ended -> file -> how many verdicts stood there: which files the verdicts under `stood` are in |
| `red`, `differ` | the tests that did not end green (with the first verdict that stood in each, and the head of pytest's report: of a test that was not run to its end, why it was not); the tests that ended differently in two processes |
| `events` | the event table every process played the tier on, as the harness's catalogue resolved it in the process |
| `files`, `processes`, `planned`, `run` | per file and per process: what ran, how long, under which `PYTHONHASHSEED`; the commit, and how many files were uncommitted |
| `digest` | a SHA-256 over what was run and how every test ended |
| `said` | a second SHA-256, over `answered`, `over` and `stood`: what was said in the run. No part of the verdict |

**Read `stood` by its heading, never as a total, and do not read `passed` as harmless.** A
verdict that stood in a test that *failed* is what the run is red for. One that stood in a
test that *xfailed* is a pinned finding, shown as the failure it is. One that stood in a
test that *passed* is one of two things:

* the harness's own teeth: a harm made on purpose to see it named, the positive of a
  finding, a judge that is handed no findings;
* **a finding that no predicate answers for**, held by a record or by a green test of its
  own: the two findings the single-step product pins by its record, and what the chokepoint
  table sets aside. These are verdicts of the strict specification on the unmodified code,
  exactly as the ones under `answered` are, and they are most of what stands in tests that
  passed. The tally lists the files they are in under that line and says which two files
  hold findings so; section 10 has the figures.

**`over` is not empty in a green run of a whole tier.** Two tests of the exploration play
one scenario under ceilings that are lower than its record, on purpose, to see a verdict
beyond a ceiling stand: 3 verdicts of FN-K's shape in one and 1 in the other, in every
process that runs the exploration's file. A whole run of tier 2 in four processes says
`FN-K 16`, and those are the harness's teeth. Anything else under `over` is a known
mechanism in a sequence where it is not on record: a verdict that stands, to be read as
one.

**The counts are of everything every process judged.** A test that every process runs is
counted in each, so the totals belong to a tier *and* a number of processes. That every
scenario, world and half is its record, to the count and to the digest, is asserted by its
own test: a green outcome already says it. A test that measures a cost repeats itself on a
loaded machine, so `judged` can move by that much between two runs and by nothing else.

**The digest is what two runs are compared by.** It is the same for two runs of one tree,
whatever `PYTHONHASHSEED` each process ran under (the runner gives every process another:
1, 2, 3, 4 by default), and it changes when a test ends otherwise, when a test is added or
dropped, or when the run is shared out otherwise.

**It does not change when one more verdict stands in a test that passes**, because no test
ended otherwise. That is what the second digest, `said`, is for: it is over what every
finding answered for, what stood beyond a ceiling, and what stood by how its test ended,
and one verdict more of any of the three changes it. It is no part of the verdict on a
run. The counts it is over were the same in every whole run of one tree whose tally was
kept; where two runs of one tree differ in it, compare their `answered`, `over` and
`stood` to find the verdict.

A run of a part of a tier (`--only`, or arguments handed on to pytest after `--`) says so
in its first line (`A PART OF IT: ...`), is held to all of the above for what it ran, and is
never the gate.

---

## 6. Reading a verdict

A verdict is something the specification said. It names a **rule** and the **clause** of
the rule that was broken, the instrument, the orders, and the numbers the rule computed.
No verdict is the only passing result.

Each rule is a harm:

| Rule | Harm | Clauses |
|---|---|---|
| I1a | exposure nobody authorised | `unauthorised` |
| I1b | exposure the risk gate was not shown | `value`, `margin` |
| I2 | the book can fill its way past what was held and authorised | `now`, `entry-fills`, `filled` |
| I3 | a position that cannot be left | `unplaced`, `final` |
| I4 | an order the broker rejects, misreads or routes elsewhere | `side`, `quantity`, `type`, `price`, `tif`, `account`, `conid`, `exchange`, `route`, `numbers`, `malformed-request`, `modifies` |
| I5a | told "not submitted" with an order on the wire | `not-submitted` |
| I5b | a success that does not name the orders the broker received | `ids`, `none` |
| I5c | a failure that says nothing is outstanding while its order is working | `working` |
| I5d | a successful cancel that never reached the broker | `cancel`, `cancel-all` |
| I5e | an audit row that values what could not be valued | `overvalued`, `unvaluable` |
| I5f | a working exit cancelled for the caller, not put back and not named | `undisclosed` |
| I6 | more than was asked, or something else | `stray`, `type`, `price`, `more`, `unasked` |
| I7 | a duplicate order | `twice`, `unstamped` |
| I8 | protection removed without need | `foreign`, `unneeded`, `unasked` |
| I9 | a replaced order lost, or live twice | `both`, `lost`, `larger` |
| I10 | protection that is not there, or is not protection | `attached`, `legs`, `reducing` |
| I11 | something fails where nobody is looking | `unanswered`, `swallowed`, `tracker` |
| I12 | a gate that refuses everything | `unplaced` |
| CP | the chokepoint lets through what no path should build | `placed`, `refused`, `structure` |

The statement of each is in `tests/invariants/execution_spec.py`, which is written to be
read in one sitting.

### What you are shown

A pinned finding run as the failure it is (`pytest --runxfail`), or a scenario in which
something stands, prints the verdict and then every step of the world:

```
Pinned: FN-B: I8/unneeded
    I8 working order 6 (SELL 40, owner operator) was cancelled, and it did not stand in the way

1. wait arrive
2. call expressive: Action(kind='expressive', conid=900001, side='SELL', qty=40.0, order_type='LMT', limit=11.0, ...) -> Report(answered=True, ok=True, order_ids=(6,), ...)
3. wait arrive
4. call simple: Action(kind='simple', conid=900001, side='SELL', qty=40.0, order_type='MKT', ...) -> Report(answered=True, ok=True, order_ids=(7,), ...)
     I8 working order 6 (SELL 40, owner operator) was cancelled, and it did not stand in the way
```

Read it like this:

1. **The rule and the clause** (`I8/unneeded`) name the harm: protection was removed without
   need.
2. **The sentence** gives the numbers in words. They are always about the broker's *true*
   position and book, never about what MMR had read.
3. **The steps** are the whole sequence, in order: what was asked (`Action`), what the
   caller was told (`Report`, structured fields only), and under each step what the
   specification said of it. A verdict a finding answered for is prefixed with the
   finding's id in brackets (`[FN-K] I5f ...`); one with no prefix stands.
4. A pinned sequence states its verdict in one line, which is also what its test is held
   to, to the number:

   ```
   I8/unneeded SIMX cover=100 owed=40 own=40 position=100 reducing=40 unacknowledged=40 working=40 orders=1 | ok SUBMITTED
   ```

   the rule and clause; the instrument; every number the rule computed that is not zero;
   how many orders it names; and after the bar what the caller was told (the call
   succeeded or failed, whether it says nothing was sent, the durable status of its intent).

Things to know when reading one:

* **A defect is named by its first verdict.** The specification judges a call in a fixed
  order, the most specific rule first (I11, I4, I7, I9, I10, I6, I1, I2, I3, I12, I8, I5).
  Later verdicts in the same step are usually consequences.
* **Sent and placed.** Whether too *much* went out is asked of everything that reached the
  broker in the call, whatever became of it (I1, I6, I9, I10). Whether *enough* did is asked
  of what the call left with the broker to trade (I3, I9, I12).
* **A cause is a fact of the world**, never something the implementation says. A reduction
  that was owed may be left unplaced only when the position report is behind, an execution
  has not been delivered, the link is down, the caller's own cancel is unconfirmed, a read
  is unanswered or storage has faulted; and then only with a refusal that is not final. An
  opening policy is never a cause, and nor is a restart.
* **`final`** means the durable record of the intent is a terminal refusal: asking again
  replays it.
* **I2 is judged after every event**, with nobody asking for anything. Such a verdict is
  traced to the call that *sent* the order, which is in the record.
* **"rests on what nobody has measured of the broker: ..."** under a verdict means its world
  exercised broker behaviour the gateway models without a measurement. Until that row of
  `UNVERIFIED.md` is measured, it may be a verdict about the model.

### What is not a verdict

The harness's own failures have names and are raised, never judged. If you see one of
these, the harness or the catalogue is at fault, not the order path:

`SpecError` (the judge was handed something it cannot judge), `ObservationError`,
`JudgeError`, `ExploreError`, `BridgeError`, `findings.Ambiguous` (one verdict has the shape
of two findings), `WorldError`, `WorldFault`, `Trespass` (a world reached for the operator's
files, the network or another process), `GatewayFault`, `Deadlock`, `Livelock`,
`ThreadStalled`, `InterpreterMismatch`.

One is an answer and not a fault: a call that hangs past its bound in virtual time
(`CallHung`) is judged, and the specification says I11.

---

## 7. Triage: when something is red

Work in this order. Each step either ends the triage or narrows it.

**1. Is the run evidence?** If the tally's first line says EVIDENCE OF NOTHING, fix the run,
not the code: the `faults` say what was missing (a process that did not end, a test nobody
ran). The log of each process is `shard-N.log` in the results directory. If the command
ended with 2 and wrote no tally, it says why on its last lines: it was refused, or a
command of its own failed. Neither says anything about the order path.

**2. Which test is red, and what did it say first?** The tally lists each red test with the
first verdict that stood in it ("says first") and the head of pytest's report. "Says first"
is the first verdict that *stood* in the test, and that is not always the new one: a test
that reproduces a pinned finding on purpose has that finding's verdict standing in it on
the unmodified tree, and it is listed first whatever else was said after it. Where the two
disagree, the report is the one to read: it is what the test failed for. Run that one test
alone, in the tier it failed in:

```bash
MMR_EXEC_MODEL_TIER=2 ./.venv/bin/python -m pytest \
  'tests/test_execution_model.py::test_every_sequence_of_a_scenario_is_judged_and_the_scenario_is_its_record[NAME]' \
  -q -p no:cacheprovider
```

**3. What kind of red is it?**

| What you see | What it means | What to do |
|---|---|---|
| A harness error by name (section 6) | The harness, the catalogue or the gateway is at fault | Fix it there. It says nothing about the order path |
| `NAME is not its record` and **something stands** | A verdict that no finding answers for, in the sequences listed, shortest first. "[the shape of FN-x: more than is on record for it in this sequence]" means a known mechanism in a new place; "[no finding has this shape]" means something new | Step 4 |
| `NAME is not its record`, counts differ, nothing stands | The sequences themselves changed: a symbol stopped applying, an order more or fewer reached the wire | Read which field differs. A change in `dead` or `performed` is a change in what applies; a change in `orders` is a change in what production sends. Then step 4 |
| `NAME is not its record`, **only the digest** differs | Some step of some sequence was told, shown or sent something else | `PYTHONPATH=tests:. ./.venv/bin/python -m execution_model.explore --sequences NAME` in both trees, and `diff` the output: the first line that differs is the first sequence that differs |
| A strict xfail **passed** (`XPASS(strict)`) | A pinned finding no longer shows. It is fixed, or the sequence no longer reaches it | Step 5 |
| A pinned finding fails with an `AssertionError` that is not `Pinned` | It says something *other* than what is pinned: one share more, another instrument, a deferral that became a refusal for good | It is a new verdict. Step 4. `--runxfail` shows it in full |
| A world of the single-step product, or a half of the chokepoint table | The same as a scenario, at depth one | Step 4 |
| A test of the SDK bridge that holds a conversion to real time | The machine was loaded (1 in 50 to 100 runs with four suites at once) | Run it again alone |

**4. Whose fault is the verdict?** Decide in this order, and do not skip ahead:

1. *The harness.* Does the sequence do what its name says? Does the symbol's `applies`
   agree with its `run`? Is the world's environment realised with real inputs?
2. *The broker model.* Is the verdict tagged with an unmeasured behaviour? Read the row of
   `UNVERIFIED.md`. If the verdict turns on it, it is a verdict about the model until the
   behaviour is measured on the paper gateway.
3. *The specification.* Is the rule asking for something no implementation could do, or
   contradicting another rule? That is a real category and it has one route: the four-point
   protocol (section 9). If you cannot produce the falsification, it is not this.
4. *Production.* What is left is a defect in the order path, or a decision the owner has
   not made.

**5. What to do with it.**

* **A defect in production: fix it or pin it. Never bend the specification, the gateway or
  the harness around it, and never skip the step.** To pin: the sequence goes into
  `tests/invariants/test_execution_path.py` under `@finding(id, harm, where...)` (a strict
  xfail that forgives nothing but its own pinned verdicts); a predicate goes into
  `tests/execution_model/findings.py` with a positive and a near-miss in
  `tests/test_execution_model_judge.py` (or into `explored.py`, with them in
  `tests/test_execution_model.py`); and the records that now carry it are taken again
  (below). Add it to section 10, under an id no other finding has. A pin is a debt and
  says so.
* **A finding that is fixed** (its strict xfail passed): take the decorator off, so the
  sequence stays as its regression test; delete the finding's entry in `findings.py`; take
  the records again; delete its row in section 10. All in the change that fixes it - which,
  for the decorator, is two commits: `tests/invariants/test_execution_path.py` is under the
  spec guard, and the guard refuses a commit that holds a file of `tests/invariants/` beside
  the implementation. The pin comes off in a commit of its own, straight after the fix, with
  the four points in its message; `fef1ba19` is how it was done.
* **A real incident adds a seed** (section 8), whether or not the harness saw it.

**Taking a record again is a reviewed act.** A record is what the unmodified code was seen
to do; re-recording it accepts whatever changed. Say what changed and why before you commit
it:

| Record | Taken by | Reviewed with |
|---|---|---|
| The exploration, `tests/execution_model/expected_counts.json` | `python tests/test_execution_model.py record [--tier N] [--shard i/n] [--to PART.json] [SCENARIO ...]`, then `merge` | `python tests/test_execution_model.py compare EARLIER.json` says scenario by scenario what changed, in the words a failing test uses; `totals` prints what the pinned totals have to be |
| The single-step product, `PINNED` in `tests/test_execution_model_table.py` | `python tests/test_execution_model_table.py PINNED` (and `FULL`) prints the table | the diff of the table |
| The soak, `RECORD` in `tests/test_execution_model_soak.py` | `python tests/test_execution_model_soak.py record [--write]` | its own comparison |
| The reach ledger, `scripts/execution_reach_baseline.json` | `python scripts/execution_reach.py record` | `python scripts/execution_reach.py report`, and every line that was not carried over |

---

## 8. Adding to it

### A symbol

A symbol is one entry of `tests/execution_model/catalogue.py`: a name (its identity, never
reused), a class, a tier, how to run it through the entry point a real caller uses, and
when it applies. It states the request and nothing about what should come of it.

1. Add it to the table it belongs in: `SYMBOLS` (a caller action: a cell of the single-step
   product), `EVENTS` (a broker event, time, the process), or `SEQUENCE_ONLY`.
2. If sequences are to have it, name it in a family's alphabet. A symbol in no alphabet is
   held by the single-step product alone.
3. The counts are pinned, so the default suite now fails and says what changed: a symbol in
   tier 1 changes the tier-1 product's record, one in a family changes every scenario of
   that family. Take those records again (section 7) and review what the new sequences
   said. A verdict that stands in one of them is a finding: step 4 of the triage.
4. Run `scripts/execution_reach.py check`: a branch the new sequences take that is on
   record as not reached makes it fail until the ledger is taken again, and its line
   retired.

A symbol that puts no order on the wire where nothing is wrong must say so (`quiet`), and a
scenario's alphabet may not carry a symbol that never applies in it: both are held by tests,
so a symbol that silently stopped doing anything is found.

### A rule

The specification is additions only.

1. Add the clause to `RULES` in `tests/invariants/execution_spec.py` and say the verdict
   where the harm can be seen. Name the harm, not the mechanism
   (`tests/invariants/README.md`).
2. In `tests/invariants/test_execution_spec.py` give it a hand-made trace that produces
   exactly that clause and a neighbour that produces nothing. The places a verdict can be
   said in are counted and the count is pinned, so a rule with no teeth does not get in.
3. In `tests/invariants/test_execution_path.py` add a green sequence through the real
   stack, and say why it is not vacuous: what the rule forbids was within reach.
4. Run tier 1. Where the unmodified code leaves the new rule, that is a finding: pin it
   (section 7). The specification stays as it is.
5. Add a seed that the rule names (below), or say which existing row it names.
6. Add its row to the table in section 6.

Adding lines to the specification never needs the four-point protocol. Changing or removing
one does (section 9). **Two additions are changed lines, and are asked for it**: a clause
added to a rule that is already in `RULES`, and a cause added to `CAUSES`, change the line
the rule or the list is written on. Give the argument; it is short (the counterexample is
the harm the new clause names).

That does not make every addition safe. Added lines can switch a rule off, and they can
loosen one, and the guard sees neither, by design. Step 2 holds the first: a rule that is
switched off fails its teeth, which is why a rule gets its teeth in the change that adds
it. **Nothing holds the second.** Two lines added above a condition that forgive what is
short of it by one share pass the guard and every teeth test: the traces of a rule are
well inside its condition or well outside it. What is added to the specification is
therefore read, line by line, by whoever reviews the change; and a seeded defect that
turns on what was loosened is what the kill matrix goes quiet on (step 5).

### A seed

A seed is a defect, as data: a file under `trader/`, the exact text that is there, the text
the defect puts in its place, and how often the first is there. A new incident adds one;
so does anybody who makes a defect to see whether the matrix would miss it.

1. Write the row in `tests/execution_model/seeds.py`: the edit, where it is from
   (`since`), the tier and the rule that should name it, and the tests in which the harness
   should go red with that rule first.
2. Run it: `scripts/run_execution_model.sh kill ID --detail`. Nothing is applied to the
   working tree: every run is in a copy.
3. Read what the red tests say first.
   * Red, and the rule named first: a kill.
   * Nothing is red: **that is the finding**. The harness has a gap. The row goes in as a
     declared survivor with its reason, until the harness is given the symbol or the rule
     that sees it.
   * Red, and no test names the rule: the harness tripped over the defect and did not find
     it. That is a declared gap in naming, not a kill.
4. What the row is held to is pinned in `tests/test_execution_kill_matrix_wiring.py`; add
   its line there.

A seed whose anchor text is no longer in the tree is refused before anything runs: the code
it re-breaks has changed, and somebody has to look at it again.

---

## 9. Changing the specification

`tests/invariants/` is the human-owned spec, and `execution_spec.py` is part of it. Two
mechanical rules protect it (`scripts/invariants_guard.py`; hooks are installed by
`scripts/install_git_hooks.py`):

* **Spec and implementation do not move in one commit.** A commit that stages a file under
  `tests/invariants/` and a file under `trader/` is refused.
* **Removing a property is a revision, and a revision carries its evidence.** The commit
  message must have the four points of `tests/invariants/README.md`:
  `Counterexample:`, `Falsification:`, `Still caught:`, `Newly allowed:`.

Both rules read what git prints as git printed it. The names of the staged files are asked
for as they are: a name that git prints in quotes (one that holds a quote, or a byte outside
ASCII) used to slip the first rule. They are asked for with renames taken apart
(`--no-renames`, BUG-455): a file of the spec that is renamed, or moved out of the
directory, is listed under the name it had as well, and a property file that is renamed to
a name pytest does not collect is taken to be deleted. And a line ends at a line feed and
nowhere else: an
assertion after a form feed or a U+2028, or in a file whose lines end with a carriage
return alone, used to slip the second.

What counts as removing a property depends on the file. In a test file it is a removed
line that holds an assertion, a test, a property decorator or a generator bound. **In a
judge** (every Python module of the spec that is not a test file, whatever it is called:
`execution_spec.py` is the one there is) **it is every removed line of code.** A judge's
rules are `if <condition>: verdict(...)`, the arithmetic the conditions are stated in, and
literal tables; none of that looks like an assertion, so until this rule existed a verdict
could be deleted, a condition loosened or a row of the policy table dropped with no
evidence asked for. Which lines are code is read off the committed file by its tokens: a
comment, a blank line and docstring prose are not. A changed line is a removed line,
whichever way it was changed, because the guard cannot tell a condition that was tightened
from one that was loosened.

A judge is read twice, and what either reading finds is a removed rule line. Once off the
staged patch, as a test file is. And once with no patch between: the judge as the commit
before has it is compared with what is staged under its name, and a line of its code that
is no longer there, in order, is removed. The second reading exists because the first is of
what git *prints*, and that was wrong twice: under `color.ui = always` no line began with
a `-`; and where git printed the lines around a change (`GIT_DIFF_OPTS`, which takes
precedence over `--unified`; `diff.interHunkContext`, which fuses nearby hunks) a removed
rule line was taken for the line a few above it, and went unseen whenever that one was a
comment or prose. The patch is now asked for with neither, without text-conversion filters
and with every file as text; and what git is told to keep out of a patch, the comparison
does not need. **A judge that is renamed or deleted is every line of it removed**: the
commit that does it is asked for the argument. Under another module's name it is still a
judge; under a test file's name, or outside `tests/invariants/`, it is not.

**A line that is kept as text and is no longer the line of code it was is a removed rule
line too**, though git shows no line going. A condition kept to the letter between an
added pair of quotes, with a loosened copy added under it, is three insertions and no
deletion, and went through until the review of 2026-12-13. The comparison holds a line of
code to what *kind* of line it is where it is staged: it is the line it was while it is
still code (prose is not), and still the first line of a statement, a line that continues
one, or a line inside a string, as it was. So the text of a condition inside a string of
any kind is no condition (prose, a bytes literal or an f-string that stands alone, a
string that is assigned), and a verdict under an added line that ends in a backslash is
the rest of that line. The commit that makes a judge unreadable for the guard (an
unfinished string, a carriage return that no line feed follows) is asked for the argument
as well: nothing shows that a line of it is still code.
`tests/test_invariants_guard_judge_rules.py` holds all of this, on a small judge and on the
real one. The hook runs under whatever `python3` is on the path, which on a Mac is the
system's 3.9: `MMR_GUARD_PYTHON=/usr/bin/python3` runs every guard those tests start under
that interpreter.

**What the guard does not see is what an added line does to the lines that are kept.** New
lines alone never trip it, by design: adding to the specification has to stay cheap. And
added lines can undo a rule every line of which is still there, in two ways that are not
held alike:

* they can **switch it off**: a `return` at the top of `Spec.end` passes the guard. That
  fails the judge's own teeth tests (`tests/invariants/test_execution_spec.py`: every
  clause of every rule has a trace that must produce it);
* they can **loosen it**: two lines above I3's condition, `if not more(owed, placed + 1):
  owed = placed`, forgive a reduction that is short by one share. That passes the guard
  **and every one of the judge's teeth tests**, whose traces are well inside a condition
  or well outside it. (So does the same loosening made in place, which is why a *changed*
  line is asked for the argument whichever way it was changed. The teeth tests' own file
  says of itself that a guard added to a rule is noticed only if one of its traces runs
  into it.)

So **what is added to a judge is held by the review of its diff**, line by line, and by
the kill matrix where a seeded defect turns on what was loosened: not by this hook, and not
by the teeth tests alone. The guard's tests show each half on the real judge: both commits
go through; on the first the judge's tests fail, and on the second every one of them
passes, while of a close that leaves one share of what is owed unplaced the real judge
says I3 and the loosened one says nothing.

The guard is review hygiene, not a security control: it does not survive
`git commit --no-verify`, and `ALLOW_SPEC_REVISION=1` overrides it. The first line of
defence for a rule that is deleted or switched off is its teeth test: deleting a rule
breaks `tests/invariants/test_execution_spec.py`, and deleting the test trips the guard.

---

## 10. Pinned findings

Every place where the code is known to leave the specification, or where the harness
showed something the owner has to decide. **None of the findings that are pinned has been
signed off, and none has been tried against the paper gateway.** Each is a strict xfail (or,
where the specification is silent, a green test that says what happens), so a fix makes its
test fail until the pin is removed with it. Where a finding is pinned by a record or held by
a green test (below), a fix changes the record or fails that test as well.

**Thirteen findings have been closed by fix units that were merged, and seven more in part.**
That is what happened to each of them when the model was brought onto the trunk that holds
the fixes: its pinned sequence passed where it was strictly expected to fail, the pin and
the predicate went, and the sequence stayed as an ordinary test that the specification
says nothing of. They are the last table of this section ("Closed by a merged fix unit"),
each with the unit and the commit that closed it and the test that holds it now. (Nine
were closed on the trunk the model was first brought onto. Two more, FN-AM and FN-AP, and
one of the ways the soak had found FN-A, were closed when it was brought onto the trunk as
of `fast-batch-17`, 300 commits later: "What the second trunk changed", below. And two
more again, FN-N and FN-AO, with half of FN-AD, when it was brought onto the final trunk,
`fast-batch-26`: "What the third trunk changed". And FN-A, in part, when it was brought
onto unit W1, which builds the owner's answer A of 2026-12-16 as it was revised to his
answers of 2026-12-18: "What unit W1 changed", the last part of this section.)

**One merged unit made two sequences WORSE for an exit, and both are pinned as findings
against it** (BUG-69, commit `d6be2b3f`: "Made worse by a merged unit", below). A model that
is brought onto fixed code can show that a fix took something away, and this is where it
did. **The repair of those two, D07b, is on the final trunk. It repairs them within the life
of a process, and both pins stand, on the line that was pinned, for what is left**: the exit
is still refused at the first asking, and once the process has restarted it is refused for
good (the same section). **A second unit, on the trunk of `fast-batch-17`, lets one opening through that
was refused before it, and that is pinned as a finding against it too** (D41, commit
`c7c5c6b8`, against FN-A: the same section). **In the same world it cuts an exit that
went out whole, and a third unit makes the service say "nothing was sent" of an exit that
was sent and has filled, when it is asked again** (BUG-182, commit `62c231c6`). The
specification has no verdict on either of those two: each is pinned to what is sent and
what the caller is told, with a strict xfail, in the same section. Both were found by the
review of the first account of that trunk, not by a run. **And what D41 lets through is
not of one world: wherever no quote is to be had, a direct exit asked while a report of
the fill before it is behind goes out for more than is left, where it waited; and one
asked beside a resting exit the broker has not acknowledged is deferred, where it was
placed** (the same
section, "The extent of it": found by setting the two trees side by side over what no
tier plays). **Since D41 a protective stop that was kept is cancelled, too, where no quote
is to be had** (the same place; found by the second review of that account, over an
alphabet its sweeps did not have). **And on the final trunk two units bring back a stop
the operator had asked to cancel, when the broker rejects the close that displaced it**
(D57, commit `3063fb2b`, and D36, commit `6cbfda59`, against FN-E, on the direct and the
approve door: the same section; found by the review of the first account of that trunk,
with a sweep outside the catalogue, and pinned strictly against both units). **The owner
decided that one on 2026-12-16, and a unit of that day builds his answer** (answer B,
"Restore it and say so"; W2, commit `08f42216`): the stop is restored, and the reply says
which order it replaces and how to cancel it again. What the caller is told is held as an
ordinary test now; the pins stand for the rule, which is behind the answer ("What the units
of 2026-12-16 changed", the last part of this section).

`tests/test_execution_model_docs.py` holds this list to the tree: every finding id that
appears in the harness is a row here, and every row is an id that appears there.

**What the pins cost.** A green run is green with all of the following suppressed, in three
ways. A tally counts the first under `answered`, and the other two under `stood`, in tests
that passed. The figures of the first two ways are the records' and those of the third the
catalogue's: `tests/test_execution_model_docs.py` computes all of them.

1. *Answered for by a predicate.* In the 15,940 sequences of tier 2 the pinned findings
   answer for 2,285 verdicts, each one produced by the strict specification and then matched
   by an exact predicate, under the ceiling on record for its sequence: FN-W 601, FN-A 515,
   FN-H 342, FN-B 320, FN-C 286, FN-M 112, FN-I 47, FN-K 42, FN-T 11, FN-AB 4, FN-G 3,
   FN-AD 1, FN-AE 1. (The record is `tests/execution_model/expected_counts.json`. Before the
   fix units it was 4,718 in 15,942 sequences: FN-J answered for 2,107 of them, FN-K for
   189, FN-L for 88, FN-D for 59, FN-AF for 10 and FN-AC for 2.) In the 19,180 cells of the
   three records of the single-step product they answer for 310 more: FN-F 171, FN-H 139.
2. *Pinned by a record, with no predicate.* Two findings of the single-step product, in the
   worlds where the broker leaves a positions or an open-orders request unanswered: new
   exposure is placed there as where nothing is wrong (FN-W of this list; the product's
   file calls it FN-V), and the refusal FN-F is about is final there. Their verdicts
   *stand*, the worlds' tests pass, and what holds them is each world's record, to the
   count and to the digest: 2,332 verdicts in the three records (256 in the tier-1 product,
   1,948 in the full product's 15,876 cells, 128 where neither read is answered): I1a
   unauthorised 1,101, I2 now 1,101, I2 entry-fills 109, I3 final 21.
3. *Held by a green test of its own.* What the chokepoint table sets aside from its columns.
   Five things (a route that is another US venue than the listing: the chokepoint's FN-W;
   and FN-Y: no conId, a quantity and a limit held as binary floats, an unknown order type),
   each in the 42 of its 50 cells in which the chokepoint
   places it: 210 verdicts CP structure and 42 CP placed. And three gate records in a state
   nobody declared (FN-AA): 3 verdicts CP placed. That is 255 verdicts in every process
   that runs the table's file, which is every process of a run. (Six things, 252 and 84,
   and 339 verdicts until 2026-12-22: the sixth was a trailing stop with no trail, which the
   chokepoint refuses since the owner's answer of that day.)

<!-- TALLY: measured -->
**In a tally** of a whole run of tier 2 in four processes (measured 2026-12-18, with unit
W1 on the published tree) that is: `answered` 2,956 (the 2,285, what predicates answer
for in the product's worlds each time one is played, and the tests that reproduce a finding
on purpose); and under `stood`, in tests that passed, 5,535 verdicts, of which 3,528 are in
the product's file and 1,756 in the chokepoint table's. And `over` is FN-K 16: the two
tests of the exploration that see a verdict beyond a ceiling stand (3 and 1 of them), in
each of the four processes. (On the published tree, before unit W1, the same run said
2,975 and 5,535: FN-A answered for 19 verdicts more, in the lag family against the broker
whose position report is half a second late. On the trunk of `fast-batch-17` it said 2,976 and
5,539: FN-AD answered for one verdict more, and four more stood in tests that held its
conversion of an entry, which D61 closed. On the tree the model was built on, before the
fix units, it said 5,922 and 5,583, and `over` was FN-J 20.)
<!-- /TALLY -->
Most of those are the second and the third way: the full product's 1,948 once, the
table's 255 in each of the four processes (1,020), and the product's other worlds as often
as a test plays them (a test every process runs is counted in each, and several tests of
the product play its worlds again to hold them to something else). The rest, in those two
files and in the other three, are the harness's own teeth. **None of the three ways is
"the debt" by itself; a green run carries all of them.**

Paths are under `trader/`. "Decision" means the specification and the code disagree and it
is not obvious which should change.

### The design's findings

Pinned as sequences in `tests/invariants/test_execution_path.py` (`test_fn_<id>_...`), with
exact predicates in `tests/execution_model/findings.py`.

| Id | Finding | Says | Where |
|---|---|---|---|
| FN-A | Between a fill and the position report that reflects it, an exit is classified and sized on the stale position: a second close goes out ungated and opens a short; the mirror case refuses a genuine close as an open. **Closed in part by unit W1** (the owner's answer A of 2026-12-16, as revised to his answers of 2026-12-18): where the position report arrives within the unit's bound after the fill (three seconds since 2026-12-19, two until then) the order waits for it, before the order lock, and is judged on the true position; against the order of messages the paper gateway was measured to send, the stale picture after an opening fill is closed. Pinned for the report that does not arrive inside the bound: "What unit W1 changed". | I1b, I1a, I6, I2, I3 final | `trading/trading_runtime.py:3935-4091`, `:11806-11827`; `trading/executioner.py:944`, `:1213` |
| FN-B | An order the broker has not acknowledged is counted twice (working trade and unconfirmed send): an exit that fits beside it cancels it, or is deferred behind its own owner's order. | I8 unneeded, I3 unplaced | `trading/trading_runtime.py:6683-6700`; `trading/executioner.py:900`, `:951`, `:1045-1096` |
| FN-C | The attached legs of an entry that has not filled are counted as working reductions: an unrelated exit cancels them and the entry later fills with no stop; another owner's resting bracket clamps a close. | I8 unneeded, I3 unplaced | `trading/executioner.py:900-901`, `:911-951`, `:1162` |
| FN-E | A failed replacement re-places an order whose cancellation the operator had already requested. **Decided by the owner on 2026-12-16** (answer B: "Restore it and say so"; the reply says so since W2). The pin holds the rule, which is behind the answer: "What the units of 2026-12-16 changed". | I6 more, I1a | `trading/executioner.py:1162-1181`; `trading/trading_runtime.py:9745-9914` |
| FN-F | An exit is refused for exit legs it would have dropped (`spec.validate()` runs before classification). Where a read is unanswered the refusal is also final: no predicate answers for that form, and the single-step product pins it by its record. | I3 unplaced, I3 final | `trading/trading_runtime.py:8198-8200`; `trading/proposal.py:498` |
| FN-G | to-market re-creates a stop leg that had ended: a stop the operator had cancelled comes back attached to the market order. | I10 legs | `sdk.py:1947-1955` |
| FN-H | A protective leg is bound to its entry's fill, not to the position: a flip's stop can wake before the position has crossed; a stop outlives the position its entry opened. **Decision.** | I2 | `trading/trading_runtime.py:5636-5671`, `:8887-8927` |
| FN-I | An exit attempted while the socket is down is journaled REJECTED: a retry with the link back replays the refusal. A second sequence is pinned for it, which a merged unit made (the link is down by production's own doing: "Made worse by a merged unit"). | I3 final | `trading/trading_runtime.py:7502`, `:6313`, `:6177`; `trading/executioner.py:1807` |
| FN-K | A cancel requested and not confirmed in time is not named in the failure of the approve path. (On the direct path and for a protective order it is named since BUG-207.) | I5f | `trading/executioner.py:1177`, `:1378`; `trading/trading_runtime.py:5855-5868` |
| FN-M | With a turnover cap on, one MARKET open on an instrument without a live stream is recorded as unvaluable and every later open is refused until it trades. Cap off by default. | I12 | `trading/executioner.py:757-770`, `:828-844`; `trading/gate_decision.py:679-685` |
| FN-T | After a restart on a database with execution history, if the start-up replay finishes before `connect()` attaches the event store, every open is refused until the 30 s replay retry, and the refusal is journaled REJECTED. | I12 | `trading/trading_runtime.py:1333`, `:1376-1410`, `:7712`, `:7825` |

### Read in the code by the design, each given its sequence

Also in `tests/invariants/test_execution_path.py`. On the first three the specification says
nothing, and nothing is forced: the sequence is green and the test says why the judge is
silent. The last is not about orders. (FN-R and FN-N, of the six the design read, are closed.)

| Id | Finding | Pinned as | Where |
|---|---|---|---|
| FN-O | `_marketable_price` and `_tier_notional` take IBKR's unset sentinel for a price. | green; no world of the model puts the sentinel in a quote | `trading/trading_runtime.py:5084`, `trading/gate_valuation.py:50-61` |
| FN-P | A close that the chokepoint clamps is reported as a plain success. | green; the judge is silent | `trading/executioner.py:1223-1249` |
| FN-Q | An entry the broker rejects is answered UNKNOWN. | green; the judge is silent | `trading/trading_runtime.py:6270-6282` |
| FN-S | The in-memory event table of the review tests raises on the events of any sequence with a fill, where the real table answers. | strict xfail | `tests/review/test_review_order_contract.py:46-58` |

### Found by the harness

| Id | Finding | Says | Pinned in |
|---|---|---|---|
| FN-V | **What is left of it, and worse than it was.** For as long as the first setup of a process is owed (the broker leaves the positions request unanswered when the process starts) no position has been read on its connection: a close is taken for an opening and refused for good. Since BUG-69 that is so in the nominal world too, where the same close was placed before. Since D07b the process that refused it places it when it is asked again after a setup has completed; it is still refused at the first asking, and for good once the process has restarted. (Its other half, the setup that died in a task nobody awaited, is closed by the same unit: "Closed in part".) | I3 final | `tests/invariants/test_execution_path.py` (`test_fn_v_a_close_asked_while_the_first_setup_is_owed_...`). No predicate: in a record FN-A's answers for it |
| FN-AK | **What is left of it.** The soak's name for the same start-up: a process that starts while the broker leaves a start-up read unanswered. Nothing is swallowed any more (closed in part); an exit asked while that first setup is owed is refused, and for good once the process has restarted, in the two ways of "Made worse by a merged unit". The fixed seed has one, in walk 29. | I3 final | `tests/test_execution_model_soak.py` (`AGAINST_THE_UNIT`, `TAKEN_AGAIN_OVER` and their tests). No predicate: in a record FN-I's and FN-A's answer for it |
| FN-U | A working order that another API client placed is invisible to reduction coordination: a close goes out in full beside it. Rests on an unmeasured broker behaviour. Outside the catalogue (one client). | I2 | `tests/test_execution_model_judge.py` |
| FN-W | While the broker leaves positions or open-orders requests unanswered, a process that has completed a setup on its connection places new exposure as where nothing is wrong: the order path never asks the broker, and reads the session's cache. (Before a setup has completed nothing opens: BUG-69.) **Decision.** | I1a, I2 | `tests/invariants/test_execution_path.py`; predicate in `tests/execution_model/explored.py`. **The single-step product (`tests/test_execution_model_table.py`) records this same finding under the id FN-V.** No predicate answers for it there: the product pins it by its record, and its verdicts stand in tests that pass |
| FN-W (the chokepoint's) | A US stock whose contract names one US venue as its route and another as its listing is sent to the first directly, not through SMART. **Decision.** **A second finding under the same id.** | I4 route | `tests/invariants/test_execution_chokepoint_table.py`, `tests/test_execution_model_table.py` (`catalogue.SET_ASIDE`). Set aside from the table's columns and held by a green test: its verdicts stand in it |
| FN-Y | The chokepoint sends on what the specification's rule for a frame refuses: a contract with no conId, a number held as a binary float, an unknown order type. No symbol hands any of the three to an entry point. (A fourth, a trailing stop that states no trail, which a caller could reach through `place_standalone_order`, is CLOSED since 2026-12-22 by the owner's answer of that day: the chokepoint's structural check refuses it before anything is cancelled for it. IB itself was measured to reject such an order, 321, on the paper gateway the day before.) | I4, CP structure | `tests/invariants/test_execution_chokepoint_table.py`, `tests/test_execution_model_table.py`. Set aside from the table's columns and held by a green test: its verdicts stand in it |
| FN-AA | The chokepoint's check of an opening token's gate record is a denylist of two words; the specification's rule is an allowlist. A check in a state nobody declared would be taken for one that passed. No path writes one today. **Decision.** | CP | `tests/invariants/test_execution_chokepoint_table.py`. Set aside from the table's columns and held by a green test: its verdict stands in it |
| FN-AB | Before the execution report of a fill has arrived, a request is read against the position as it was before the fill. Rests on an unmeasured broker behaviour. **Decision.** | I1b, I3 final | `tests/test_execution_model.py`; `explored.py` |
| FN-AD | A cancel asked while the socket is down is not answered: the caller is handed an exception where every other request made then is handed a refusal. So is the conversion to market of an EXIT, whose first act is that cancel. (The conversion of an entry asks the server a question first since D61, and is answered: closed in part.) **Decision.** | I11 unanswered | `tests/test_execution_model.py`; `explored.py`; `tests/test_execution_model_bridge.py` (the conversion of an exit) |
| FN-AE | The half of a position-crossing request that opens is not sent once the broker has rejected, inside the call, the half that reduces. **Decision**, not obviously a bug. | I12 | `tests/test_execution_model.py`; `explored.py` |
| FN-AG | The SDK refuses to approve a PENDING proposal past its time to live in every world; the specification's policy table refuses it only where an approved one is asked for. **Decision** (most likely the table lacks a row). | I12 | `tests/test_execution_model_bridge.py` |
| FN-AH | `approve` takes the instrument of its order from the proposal's metadata in preference to the field that was reviewed. (The quantity is the reviewed one since BUG-06.) | the specification is silent; a green test says what happens | `tests/test_execution_model_bridge.py` |
| FN-AL (provisional) | The chokepoint's structural check reads the order and not the contract: a contract the encoder cannot write passes it, the send raises, the intent ends UNKNOWN, and for thirty seconds its reservation defers every other exit of the instrument; a stop cancelled to make room is not put back. | see its test | `tests/test_execution_reach.py` |
| FN-AN (provisional) | Forex is exempt from the margin check and the concentration check, and what is forex is read off `secType` as the caller states it. Rests on an unmeasured broker behaviour. | see its test | `tests/test_execution_reach.py` |

### Closed by a merged fix unit

No pin, no predicate and no ceiling is left for any of these. The sequence that showed each
is an ordinary test now: where the verdict comes back, it stands and the test fails.

| Id | The finding, as it was | Closed by | Held now by |
|---|---|---|---|
| FN-D | The direct path valued a short-opening SELL limit at its limit: `SELL 20000 LMT 1` on a $10 stock passed a 10 % cap that refuses it on the approve path; with no quote it still opened. | BUG-01, commit `94a48c31`: the direct path values an opening order no lower than the documented rule | `tests/invariants/test_execution_path.py` (`test_fn_d_...`, two sequences): the short is refused with nothing sent |
| FN-J | An exit placed through the approve path did not say which working exits it cancelled. | BUG-05, commit `b03a1e9c` (the service's reply); BUG-55, commit `cf00564f` (a flip with both halves placed); the SDK half, commit `5617bbd3` (a success through `MMR.approve` hands the warnings on) | `tests/invariants/test_execution_path.py` (`test_fn_j_...`, two sequences); `tests/test_execution_model.py` (`test_an_exit_through_the_approve_path_names_what_it_cancelled_whatever_it_then_answers`) |
| FN-L | A direct flip that places both halves lost the record of the exits its reduction cancelled. | BUG-55, commit `cf00564f` | `tests/invariants/test_execution_path.py` (`test_fn_l_...`); `tests/test_execution_model_soak.py` (`test_a_direct_flip_as_reported_names_what_it_cancelled`) |
| FN-R | The diagnosis a refusal carries printed `ib_connected` and `storage_connected` under each other's names. | BUG-430, commit `24bdff1b` | `tests/invariants/test_execution_path.py` (`test_fn_r_...`) |
| FN-AC | Two working orders that a rejected protective order displaced together are put back one at a time: where they were alternatives, putting the second back cancels the first again, and the answer reported both as re-placed. | BUG-05, commit `b03a1e9c`: the answer is true now (the one that was cancelled again is reported as not restored). **Closed as a verdict only.** At the broker nothing changed: the take-profit is still lost. (The owner's decision 4 is built since D36, commit `6cbfda59`: each is put back no larger than the position; two alternatives are still put back one after the other) | `tests/test_execution_model.py` (`test_two_alternatives_put_back_one_after_the_other_are_reported_as_they_ended`) |
| FN-AF | An exit through the approve path that the broker rejects inside the call had cancelled the caller's working orders; they were not put back and not named. | BUG-05, commit `b03a1e9c`: they are named. And, on the final trunk, D36 (BUG-05, commit `6cbfda59`, the owner's decision 4): they are put back, each no larger than the position. Of the two waiting legs of a bracket the stop comes back, as an order of its own that is live against the position; putting it back cancels the take-profit that was put back before it, which the failure names as lost (what FN-AC was) | `tests/test_execution_model.py` (`test_an_exit_through_the_approve_path_that_the_broker_rejects_puts_the_stop_back_and_names_the_leg_that_is_lost`) |
| FN-AI | An answer the service made of an exception inside a placement carried no `client_intent_id`, and did not say `not_submitted` where the journal says REJECTED with no order reserved. | BUG-30, commits `044611fc` and `078f303c` | `tests/test_execution_model_bridge.py` (`test_the_record_of_a_conversion_whose_placement_raised_is_named_in_its_answer_and_says_nothing_was_sent`) |
| FN-AJ | `mmr to-market N` asked again converted the order again, whatever had become of it: after a conversion that went through, the order was placed a second time. | BUG-32, commit `cf9171d5` (the owner's decision 39: "Refuse both: also when the re-issue would reduce a position"). The retry after the SDK gave up is refused too once the broker has cancelled the limit: the position then has no exit until `mmr close` | `tests/test_execution_model_bridge.py` (`test_a_conversion_asked_again_after_it_went_through_is_refused_and_places_nothing_more`, `test_the_retry_the_sdk_asks_for_after_it_gave_up_is_refused_once_the_broker_has_cancelled_the_order`) |
| FN-AK (the reach ledger's, provisional) | The record of the working exits a call displaced outlived the call: the next protective order that was refused put the *earlier* call's stop back, which cancelled the caller's working close, and the answer named neither. **A second finding under the same id.** | BUG-05, commit `b03a1e9c`: the record is read by the placement that made it, or discarded | `tests/test_execution_reach.py` (`test_finding_fn_ak_a_protective_order_that_is_refused_touches_nothing_another_call_displaced`) |
| FN-AM (provisional) | The execution spec's validation took IBKR's unset sentinel (1.797e308: finite and positive) for a leg's price: an opening entry was previewed for margin and staged at the broker before the leg was refused, then cancelled, and its intent ended UNKNOWN. | BUG-246, commit `a29a4062` (the half of unit C30 that was kept): where the legs of an OPENING entry are judged, a price or a distance that is "no value" is refused before the margin preview; nothing is previewed, staged or sent, and the intent is REJECTED | `tests/test_execution_reach.py` (`test_finding_an_opening_entry_whose_leg_is_the_unset_sentinel_is_refused_before_the_broker_is_asked_anything`) |
| FN-AP (provisional) | A trailing-stop amount that is the unset sentinel passed validation, and on a SELL entry nothing after it refused it: the entry was answered as placed, with a TRAIL leg that states neither a percent nor an amount. | BUG-246, commit `a29a4062`: refused as FN-AM's is, on a SELL as it always was on a BUY | `tests/test_execution_reach.py` (`test_finding_an_opening_entry_whose_leg_is_the_unset_sentinel_is_refused_before_the_broker_is_asked_anything`, `test_a_trail_that_is_a_distance_is_placed_and_the_sentinel_is_refused_on_either_side`) |
| FN-N | On the direct path a close that failed put back nothing: the stop it displaced was named and stayed cancelled. The sequence that came nearest (the broker rejects the close inside the call) was answered as a success, on the receipt, and left the position with no stop and no close. | D57 (BUG-05, commit `3063fb2b`; the owner's decision 4 and his answer Q04 of 2026-12-15): a direct `close` or `sell` that cancelled the caller's exits waits, under the order lock and bounded, for the broker's verdict, answers a rejection with a failure and puts the exits back. **Not built, and not this sequence**: a close refused cleanly after its stop is gone and before anything is sent (the owner's N1); no sequence of the model makes one | `tests/invariants/test_execution_path.py` (`test_fn_n_...`) |
| FN-AO (provisional) | The status of a flip's opening half, and whether a refusal was journaled RETRYABLE or REJECTED, was read off the *wording* of the refusal, which carries text the caller supplied (the symbol, the owner's name): a flip on a contract whose symbol is the word UNKNOWN was journaled UNKNOWN where the same flip is PARTIAL. | C13 (BUG-180, commits `f2eb0de9` and `9063e2d4`): the trader states what it filed in a field, and the refusal for the hour states its class where the server read the order as opening | `tests/test_execution_reach.py` (`test_finding_fn_ao_what_an_intent_is_journaled_as_does_not_hang_on_a_word_of_the_request`, `test_finding_fn_ao_a_flip_is_journaled_by_a_word_of_the_request_and_the_specification_has_no_word_for_it`) |

**Closed in part, and still pinned for the rest.** FN-K: a cancel that is not confirmed in
time is named on the direct path and for a protective order since BUG-207 (commit
`258e35f6`); the unit did not build the approve path, and the pin is of that path now.
FN-W: BUG-69 refuses every opening until a setup has completed on the connection, so the
open of the finding's first pinned sequence (asked while a reconnect's setup waits for the
positions) is refused; on a process that had synced before the broker went quiet the open
is still placed, and that sequence carries the pin. FN-AH: `MMR.approve` sends the quantity
that was reviewed since BUG-06 (commit `5617bbd3`); the instrument is still taken from the
proposal's metadata (the owner's decision 24 is not built). FN-V, and FN-AK as the soak
named the same start-up: a first connect whose start-up sync the broker left unanswered
died in a task nobody awaited, the process stayed up with no pulse and no positions, never
asked again, and refused an exit for good as an open. BUG-69 (commit `d6be2b3f`, the
owner's decision 17a) closed the first half: the setup is run again through the reconnect
path, nothing is swallowed, and a close asked after a setup has completed is placed
(`test_fn_v_a_process_whose_first_sync_was_not_answered_asks_again_and_lets_the_position_be_left`;
in the soak, `test_a_process_that_starts_while_a_read_goes_unanswered_runs_its_setup_again`).
The second half stands for as long as that first setup is owed, and the unit made it worse:
the next paragraphs. FN-AD: the conversion to market of an order that OPENS, asked with the
link down, is answered with a refusal since D61 (BUG-64, commit `2085429a`: "to-market asks
before it cancels"), where it ended in the exception of the cancel it asked for first
(`test_a_conversion_of_an_entry_asked_with_the_link_down_is_answered_with_a_refusal`, in
`tests/test_execution_model.py`); a cancel asked alone, and the conversion of an exit, still
end in it, and the finding is pinned on those. FN-A: since unit W1 an order asked right
after a fill of the service's own order waits, before the account order lock, for the
position report of that fill, at most until the unit's bound after it (three seconds
since 2026-12-19, two until then), and is judged on the position the report brings. Against a broker whose position report is half a second late
every verdict the finding answered for is gone (19, in 13 sequences of the lag family),
and nine strict xfails of the findings against D41 are ordinary tests there; against a
broker that sends a fill's messages in the order the paper gateway was measured to send
them, the stale picture after an opening fill is closed. Against the broker that holds its
position report back every verdict is still said, after the bound, and the finding is
pinned on that ("What unit W1 changed", the last part of this section;
`test_finding_a_direct_order_with_nothing_left_to_reduce_sends_nothing_where_a_proposal_is_asked_for`
in `tests/test_execution_reach.py` is one sequence held on both sides).

### Made worse by a merged unit

**BUG-69, commit `d6be2b3f`** ("a subscription setup that does not complete is run again; no
opening until it has"; the owner's decision 17a: "Retry, never exit: force the reconnect
path with one ERROR; opens refused, exits served until setup completes"). The unit's message
says no exit is affected. Two are, and each was placed on the tree before the unit, where
the failed setup left the socket up and every request went the way it goes where nothing is
wrong. Both are strict xfails of `tests/invariants/test_execution_path.py` that name the
unit; neither has been tried against the paper gateway.

| Sequence | Before the unit | Since | Pinned as |
|---|---|---|---|
| 100 held. A process starts while the broker leaves the **positions** request unanswered. A minute on (the link is up, the setup is owed, no position has been read on the connection) a close of 40 is asked. The broker answers, a setup completes, and the same intent is asked again. | SELL 40 MKT placed (it went the way of an opening, which the nominal world admits) | Nothing is sent: "IB subscriptions are not set up on this connection (setup pending or being retried); new exposure is disabled", journaled REJECTED, at every instant from the restart until the broker answers, on both paths; asked again under its intent, it is refused for ever. `I3/final`, with the link up | FN-V: `test_fn_v_a_close_asked_while_the_first_setup_is_owed_is_not_refused_for_good_as_an_open` |
| 100 held. A process starts while the broker leaves the **open-orders** request unanswered. A close of 40 is asked at once, and again once a setup has completed. | SELL 40 MKT placed | For the seconds of the reconnection the unit forces, the link is down by production's own doing, and the close meets FN-I: journaled REJECTED, refused for ever under its intent. `I3/final`, with the link down. (Asked five seconds later, with the link back and the setup still owed, it is placed.) | FN-I, a second sequence: `test_fn_i_an_exit_asked_while_production_reconnects_to_run_its_setup_again_is_not_refused_for_good` |

**Neither has a predicate of its own, and two older findings answer for them in a record.**
The structured record of a step does not say why the link is down or why no position was
reported, so FN-I's predicate holds of the second and FN-A's (the mirror: a reduction
refused as an opening while the position report is behind) of the first. Narrowing those
two predicates is not done. What holds the two meanwhile: the two pins above, which are
lines and not predicates and are judged with nobody answering;
`tests/test_execution_model_soak.py`, which plays both in a walk's own world and holds each
to its verdict and to who answers
(`test_an_exit_asked_while_a_first_setup_is_owed_is_refused_for_good_and_two_older_findings_answer_for_it`);
and two tests of tier 3, which take the walks: one holds the one such verdict a record carries
to being that one, and one puts every verdict a finding answers for in every walk of the fixed
seed to a detector that reads the steps before (was it the broker or the process that took the
link away; has the process been reported the position since it started), and holds that no
other walk has one. A record that is taken again over another such verdict fails there. **That one is
in the soak's record of the fixed seed: walk 29, symbol 29**, a cover of 100 against a short
of 290 asked right after a restart in the world where the open-orders request goes
unanswered. When that record was taken again on the trunk, FN-I's count in that walk went
from 0 to 1, under a sentence ("no finding answers for more than it did") that is true of
the totals and false of that walk. What the record was taken again over is now said walk by
walk at the foot of the soak's file (RECORDING): 77 walks draw the same symbols on both
trees and differ in 76 caller actions, of which 74 say less with the same orders sent and
2 are this instant of walk 29; walks 58 and 68 draw other symbols, and in neither is a
reduction left unplaced.

**D07b (commits `17cb32c3` and `b24be8c8`, on the final trunk; the owner's decision 17a
again): what it repairs of the two, and what is left.** The unit does not change the first
answer: an exit asked while the first setup is owed, or while the link is down for the
reconnection the unit before it forces, is refused as it was and journaled REJECTED as it
was, so the specification says `I3/final` of that step as it did, and both pins are the
strict xfails they were, on the line that was pinned. What the unit changes is what comes of
the refusal. **The process that made it remembers it, and when the same intent is asked
again after a setup has completed the exit is placed**: SELL 40 MKT, SUBMITTED, in both
sequences, where it was refused for ever. Each pin now holds that first, with a `must` that
no xfail forgives. **And each holds what is left, in a second world: the process restarts
before the caller asks again, the memory is gone with it, the row is what is left, and the
refusal is replayed, for good**, with the link up and every read answered. The unit's own
report says both things of itself (what it stopped at: a mark that outlives the process
needs a write its journal's property does not allow, which is the owner's to decide; and an
exit asked inside the two windows goes out at the repeat of its intent, not at the first
asking, where decision 17a says "exits served until setup completes"). So the two findings
against BUG-69 are narrower than they were and are not closed, and they are findings against
D07b for what is left. Walk 29 of the soak's fixed seed is as it was: its cover is refused at
the first asking, the walk does not ask again, and FN-I answers for it in the record.

**D41 (BUG-66), commit `c7c5c6b8`** ("a reduction waits for no quote"; the owner's decision
16a), **against FN-A and FN-AB.** Found by the reach ledger on the trunk of `fast-batch-17`: the
sequence was a probe of two of its lines, stopped taking their branch, and was looked at.
It is of every world in which no quote is to be had, and not only of the probe's ("The
extent of it", under the table).

| Sequence | Before the unit | Since | Pinned as |
|---|---|---|---|
| 100 held, where an approved proposal is asked for AND no quote is to be had, against a broker whose position report is late. An exit of all 100 at the market; it fills; a direct SELL of 150 at the market. | The third request waited under the order lock for its quote (fifteen seconds on a silent market); the position report landed in the wait; the order was all opening when the order path read the position, and it was refused: REJECTED, "nothing was sent", no frame. Nothing stood | Nothing is read before the lock for an order that may not open, nothing waits, and the order is split on the position REPORT, which still says 100 (the process has been told the execution). **SELL 100 MKT is placed with nothing held**, as the "reducing" half; the caller is told PARTIAL. `I1a/unauthorised` (100 beyond), `I2/now`, and `I2/now` a second later | `test_a_sequence_that_was_a_probe_places_an_unapproved_market_order_since_a_reduction_waits_for_no_quote` (green, to the number) and the strict xfail `test_finding_a_direct_order_with_nothing_left_to_reduce_sends_nothing_where_a_proposal_is_asked_for`, both in `tests/test_execution_reach.py` |
| The same world and broker, the other direction. 100 held; a BUY of 100 through an approved proposal; it fills (200 held, the process has been told the execution, the report still says 100); a direct SELL of 150 at the market, all of it a reduction. | The request waited fifteen seconds for its quote; the report landed in the wait; **SELL 150 MKT was placed whole**, SUBMITTED | Nothing waits, and the order is split on the report: **SELL 100 MKT is placed and the other 50 shares of a genuine reduction are refused** as an opening that needs an approved proposal; the caller is told PARTIAL. The specification says nothing on either tree (a report that is behind is a cause it knows, and the refusal is not final) | `test_in_the_same_world_an_exit_of_150_with_200_held_goes_out_for_100_since_a_reduction_waits_for_no_quote` (green, to the frame) and the strict xfail `test_finding_a_direct_exit_of_150_with_200_held_goes_out_whole_where_a_proposal_is_asked_for`, both in `tests/test_execution_reach.py` |

**So the unit cuts an exit in that world as well as placing an opening.** The harm is
FN-A's both times (its first row and its mirror: "refuses a genuine close as an open"),
and of the first sequence FN-A's predicate answers for all three verdicts: the unit did
not make the defect, it took away a wait in which, where no quote is to be had, the report
used to arrive. Where a quote is to be had, both trees cut the exit to 100 alike. The decision
that backs the unit is about what a reduction waits for, and says nothing of an order that
has nothing left to reduce, nor of one that is a reduction by more than the report shows.
No tier's record carries either (no world of the catalogue has both conditions; a record
would show FN-A answering for the first and nothing at all of the second): the pins are
the only place they are said. The second was not in the first account of this trunk: the
review of the first found it, by turning the sequence round.

**Since unit W1 all of it is of a position report that does not come within the unit's
bound after the fill** (three seconds since 2026-12-19; two, the figure of the owner's
answer, until then). An order asked right after a fill now waits, before the order lock, for
that fill's position report ("What unit W1 changed", the last part of this section).
Against the broker whose report is half a second late (`position-late`) every sequence of
this part that turns on a POSITION report waits for it and is what it was before D41:
those rows are ordinary tests there. What the tables of this part say is what happens
where the report does not come inside the bound: the tests that hold the verdicts are
staged against the broker that holds its report back (`position-held`), each is said
2.95 s after the request (1.95 s while the bound was two seconds), and each strict xfail
is on its row there. The rows of the
EXECUTION report and of the acknowledgement are not that unit's, and are as they were.

**The extent of it: every world in which no quote is to be had, the catalogue's own among
them, against a broker that is late.** The probe's world was where a probe happened to
be. After the review the two trees were set side by side over what no tier plays, in
three sweeps that are not part of the model. Each plays its sequences strictly, on the
tree before the merge and on this trunk, in fourteen of the sixteen worlds that refuse
new exposure with one thing wrong (not the two in which a start-up read goes unanswered)
and in twelve put together from them, against all nine brokers (234 pairs of a world and
a broker):

| Sweep | Sequences in which every symbol applies, on each tree | Pairs in which a frame, a success or durable status, or a verdict differs |
|---|---|---|
| from a long of 100: a request; a fill or a partial fill; an exit or a protective order | 13,446 | 18 of 234 |
| the same from a short of 100 | 7,254 | 18 of 234 |
| from a long of 100: a working exit or stop, and a request at once | 18,018 | 10 of 234 |

**Where the market is not silent, nothing differs**: no frame, no success or durable
status and no verdict, in any of the sixteen such worlds against any broker (the worlds
whose quote is -1 or unset are among them: there the answer comes at once). Every
difference is in the ten worlds in which no quote is to be had (`quote-silent` alone, and
with no gate, a breached loss limit, an unreadable PnL, a refused margin preview, a
denying filter, the approver tier, a restore marker, a proposal asked for, the sessions
shut) against three of the nine brokers: the ones whose position report
(`position-late`), execution report (`exec-late`) or acknowledgement (`ack-late`) trails.
(That is true of those three sweeps and not of the extent: a fourth broker and two more
shapes were found over another alphabet, under the table.)
The same sequences differ in each of those worlds, in the same way, and from a short as
from a long. What a direct order does there now is what it does on both trees where a
quote IS to be had: it is read before the broker has caught up (FN-A; FN-AB; FN-B). Until
D41 a silent market made every direct order wait fifteen seconds for its quote under the
order lock, and by then the broker had, so those three findings could not be reached
there. In the catalogue's own world `quote-silent`:

| In `quote-silent`, from a long of 100 | Before the unit | Since |
|---|---|---|
| position report behind; an exit of the whole position has filled (a direct exit, an approved one, or the protective stop); a direct SELL of 100 (or of 40) at the market | refused, REJECTED, nothing sent | **SELL 100 MKT goes out with nothing held**, SUBMITTED: a short at the market, where an open at the market is refused for want of a quote. `I1a/unauthorised`, `I2/now` twice. FN-A answers |
| position report behind; 40 of the 100 have been sold; a direct SELL of 100 | SELL 60 MKT, PARTIAL | SELL 100 MKT with 60 held: `I1a/unauthorised` (40 beyond), `I2/now` twice. FN-A answers |
| position report behind; an exit of 100 has filled for 40 and its rest is working; a direct SELL of 40 | the working rest is cancelled and named, SELL 40 MKT | SELL 40 MKT goes out BESIDE the 60 still working: 100 can sell against 60. `I2/now` twice. FN-A answers |
| EXECUTION report behind; an exit of 100 has filled for 40; a direct SELL of 100 | the working rest is cancelled and named, SELL 60 MKT, PARTIAL | the rest is cancelled and named, and SELL 100 MKT goes out with 60 held: `I1a/unauthorised`, `I2/now` twice. **No finding answers**: FN-AB's predicate knows this harm as an open the gate was never shown (I1b, where nothing refuses an open), and in a world that refuses it is a shape of no register |
| acknowledgement behind; a resting exit of all 100 that the broker has not acknowledged; a direct SELL of 100 at the market | the resting exit is cancelled and named, SELL 100 MKT, SUBMITTED | **the exit is DEFERRED, nothing sent** (RETRYABLE): `I3/unplaced`. FN-B answers |
| acknowledgement behind; a resting exit of 40 that the broker has not acknowledged; a direct SELL of 40 at the market | SELL 40 MKT beside it, nothing cancelled | SELL 40 MKT, and the resting exit is cancelled though it was not in the way: `I8/unneeded`. FN-B answers |

Seven sequences hold the six rows, each to the frame, to the number and to who answers,
each with a strict xfail that names the unit
(`test_where_no_quote_is_to_be_had_a_direct_exit_is_read_before_the_broker_has_caught_up_since_it_waits_for_no_quote`,
`test_finding_where_no_quote_is_to_be_had_a_direct_exit_is_what_the_position_allows_and_no_more`,
in `tests/test_execution_reach.py`). In the other seven sequences that differ in a world
against `exec-late` nothing more is sent than was: six are refused as they were
(RETRYABLE where it was REJECTED, with a cancel written for the exit before, which has
in truth filled), and one is told SUBMITTED where it was told PARTIAL, of the same order.
**No record could have shown any of it**: every one of
the 103 scenarios of the three tiers in a world that states an opening policy is against
the prompt broker
(`test_no_scenario_pairs_a_world_that_refuses_with_a_broker_that_is_late`), so sequences
of the catalogue's own world went unplayed, and the verdict that no finding answers for
would stand in the first scenario that paired the two (section 11). The unit did what the
owner decided (a reduction waits for no quote): what it uncovered is FN-A, FN-AB and
FN-B, which are the owner's to fix or to accept, and were as they are wherever a quote
is to be had.

**Two more shapes and a fourth broker: the three sweeps had no entry with attached legs
and no cancel.** Found by the second adversarial review of that pass (2026-12-16), with
sweeps of its own over what those three did NOT have: an entry with attached legs, or a
strategy's order, as the first symbol; and a cancel, a drop, a restart or a rejection in
the middle (6,815 sequences a tree, 4,693 in which every symbol applies, strictly, on the
tree before the merge and on the trunk of `fast-batch-17`; against the prompt broker
nothing differs but what `cancel-all` names). Nothing on the final trunk repairs either:
both were played on it and are pinned to the frame.

| In `quote-silent`, from a long of 100 | Before the unit | Since |
|---|---|---|
| position report OR execution report behind; an entry of 100 with an attached stop has filled (200 held) or filled for 40 (140 held), the stop is awake; a direct SELL of 100, or of 40, at the market | the exit waited fifteen seconds for its quote and went out BESIDE the stop: nothing cancelled, no verdict | **the STOP IS CANCELLED** and named, the exit is placed, SUBMITTED; once it fills, what is left of the position has no stop. `I8/unneeded` (of the 200 held, 100 are owed to the exit and 100 were the stop's). **No finding answers**, under either broker: neither FN-A's nor FN-AB's predicate has an I8 shape |
| a CANCEL the broker has not confirmed (`cancel-late`): a strategy's stop over all 100, the operator's cancel of it, and a direct SELL of 100, or of 40, at once | SELL placed, SUBMITTED (the cancel was confirmed inside the wait) | **DEFERRED, nothing sent** (RETRYABLE, "not submitted"), behind another owner's order whose cancel is not confirmed; when the cancel lands nothing is working: 100 held with no stop and no exit until the caller asks again. No verdict on either tree |

So what D41 changed is against FOUR of the nine brokers, in eight shapes, and TWO verdicts
of the extent are of no finding's shape: FN-AB's harm where the world refuses an open (I1a
and I2: the fourth row of the first table), and the cancelled stop (`I8/unneeded`, under
`position-late` and under `exec-late`). Each would stand in the first scenario that paired
`quote-silent` with such a broker. **The cancelled stop is worse for a protective order**,
and it is not of the silent market: in the nominal world the same sequence says the same
line with nobody answering, on both trees (no scenario of the lag family has an entry with
legs, so no record holds it). It is FN-A's and FN-AB's harm in a shape neither register
has, reached since D41 where no quote is to be had. The deferral is the coordinator's rule
on both trees (where a quote is readable both defer alike; the owner's decision 67 is
about retrying such a deferral), low in harm, and by the standard of the fifth row of the
first table an exit that went out and now does not. Six rows hold the first, each to the
frame and with a strict xfail that names the unit
(`test_where_no_quote_is_to_be_had_a_direct_exit_cancels_a_stop_it_fits_beside_since_it_waits_for_no_quote`,
`test_finding_where_no_quote_is_to_be_had_a_direct_exit_that_fits_beside_a_stop_leaves_the_stop`;
`test_where_a_quote_is_readable_the_same_exit_cancels_the_same_stop_and_nobody_answers`
for the nominal world); two exact tests hold the second, with no strict pin, because no
rule and no decision says what it should be instead
(`test_where_no_quote_is_to_be_had_a_direct_exit_is_deferred_behind_a_cancel_the_broker_has_not_confirmed`).
All in `tests/test_execution_reach.py`. No rule, predicate or record changed for either.

**BUG-182 (fix unit C14), commit `62c231c6`** ("a refusal made before the trader is asked
states that nothing was sent"; no decision of the owner's: the unit is a fix), **against
the caller of an exit that asks again.** Found by the review of the records that were taken
again on the trunk of `fast-batch-17`, in the 31 scenarios that only tier 3 explores, which
had been accepted on their counts ("What the second trunk changed", below).

| Sequence | Before the unit | Since | Pinned as |
|---|---|---|---|
| 100 held (or 100 short), where an approved proposal is asked for. An exit of the whole position through the approve path (or a flip of 150 whose reducing half is the whole position), placed, journaled SUBMITTED (PARTIAL); it fills; **the same intent is asked again**. Seven sequences of the four scenarios of tier 3 alone whose world asks for a proposal, and the direct path alike in a sequence no scenario has. | The service's handler reads the position as it is now (nothing held), takes the order for an opening and refuses it before the Trader, which knows the intent, is asked. Nothing is sent. The answer is a failure that leaves "not submitted" unset | The same refusal, with nothing sent, **says "not submitted"** (`SuccessFail.never_sent`), beside the intent's durable row, which says SUBMITTED or PARTIAL: an order of this intent reached the broker and has filled. No order differs. The specification says nothing: I5a holds "not submitted" to the frames of the call | `test_an_exit_that_has_filled_and_is_asked_again_where_a_proposal_is_asked_for_is_told_nothing_was_sent` (green, to the field, eight sequences) and the strict xfail `test_finding_an_exit_that_was_sent_is_not_told_that_nothing_was_sent_when_it_is_asked_again`, both in `tests/test_execution_reach.py` |

Of the CALL the statement is true, and of the 30 other answers that changed in those
scenarios (a NEW request, which has no row) it is simply true. Of an INTENT that is asked
again it is false, and "nothing was sent for this intent" is how the specification's own
record of an answer names the field (`Report.not_submitted`). (Where the Trader is asked
the same thing, in a world that asks for no proposal or while part of the position is
still held, it answers UNKNOWN, "intent already claimed; reconcile reserved broker
orders", with the row, and does not say "not submitted". That is also what the owner
decided a repeated exit intent is answered, wherever the question was put to him:
"repeats answered already-claimed" (decision 62), "UNKNOWN reply, claim kept" (decision
71). No decision is about the door.) The unit's message says that
`sdk.approve` and the strategy executor already filed these refusals as never sent, by
their words, so no filing changed; what is new is the service's structured statement,
which a caller is told to rely on instead of the words. **Whether I5a is to read the
intent is the owner's**: a clause added to a rule is one of the two additions that are
asked for the argument (section 8, "A rule"), and none was made. Low in harm, and it is
what the caller of an exit is told.

**D57, commit `3063fb2b`, and D36, commit `6cbfda59`** (the owner's decision 4 and his
answer Q04 of 2026-12-15: after the broker rejects a replacement, the exits that were
cancelled for it are put back, sized to the position; a direct close or sell waits for the
broker's verdict), **against FN-E, on two more doors.** Found by the adversarial review of
the third pass (2026-12-16), with a sweep of its own outside the catalogue's scenarios. It
was NOT in the first account of that pass, which said that nothing a rule names was made
worse: that was true of the catalogue's sequences only ("What a put-back brings back",
under "What the third trunk changed").

| Sequence | On the trunk of `fast-batch-17` | Since | Pinned as |
|---|---|---|---|
| 100 held under a stop, against a broker that confirms a cancel a third of a second late. The operator cancels the stop; before the broker has confirmed, a **direct close** of all 100 is asked, and the broker rejects it (`protect.stp > cancel.oldest > reject-next-201 > simple.sell-100-mkt`). | SELL 100 MKT sent, SUBMITTED on its receipt, the stop named as cancelled; nothing live at the end. No verdict | The close is rejected and the call **re-places the stop the operator had asked to cancel**: SELL 100 STP at 9, the one order live at the end. The reply ("Previous protective order(s) re-placed as [8].") had no word that its cancel had been asked for; since W2 it goes on "Order 8 replaces order 6, whose cancellation had been asked for and not yet confirmed when this placement displaced it: cancel order 8 if that exit is still not wanted (`mmr cancel 8`)." `I6/type`, `I6/more`, `I1b/value` (D57) | `test_a_close_the_broker_rejects_brings_back_the_stop_the_operator_had_asked_to_cancel` (green, to the frame and to who answers) and the strict xfail `test_finding_a_close_the_broker_rejects_does_not_bring_back_a_stop_the_operator_had_asked_to_cancel`, both in `tests/test_execution_reach.py`, row `direct` |
| The same, and the close is asked **through the approve path** (`... > approve.sell-100-mkt`). | A failure: "Working exit order(s) [6] were CANCELLED ... NOT re-placed". Nothing live. No verdict | The same stop is back, with the same three verdicts (D36) | the same two tests, row `approve` |

**It is FN-E, on the two doors the units opened, and FN-E's predicate answers for one of
the three verdicts.** The specification never owed a put-back to an order whose cancel the
caller had itself asked for (`Spec._put_back`: "`displaced` never holds an order whose
cancellation the caller had itself asked for"), so the stop that comes back is a new order
of another type than was asked (I6), beyond what the request needed (I6 `more`), that the
gate was not shown (I1b). Under the exploration's own register the `I6/more` is answered
by FN-E and the other two STAND. **The owner had not decided it when it was pinned, and
has since**: it was question 142 (BUG-216) of the second decision brief ("Once decision 4
is built, the same question arises after a rejected close or approval"), and his answer B
of 2026-12-16 is "Restore it and say so". Unit W2 (commit `08f42216`) builds the saying,
on these two doors and on FN-E's own, and changes no frame: the stop still comes back,
which is now what he decided, and the three verdicts are what a rule that is behind his
answer says of it ("What the units of 2026-12-16 changed": what is closed, and what the
two strict xfails hold since). The catalogue cannot show it: every one of
its sequences with a rejection is against the prompt broker, where a cancel is confirmed
at once. In the review's sweep 58 sequences against `cancel-late`, from a long and from a
short, have it. Not tried against the paper gateway.

**And FN-AE's harm at the direct door (D57).** A direct order through zero whose closing
part the broker rejects (`protect.stp > reject-next-201 > simple.sell-150-mkt`, 100 held):
until D57 both parts went out whatever the broker said of the first (SELL 100 MKT and
SELL 50 MKT, SUBMITTED, nothing said); now the call fails ("... the closing part of an
order through zero ... Its opening part (50) was not sent."), and the stop it displaced is
put back. `I12/unplaced`, the verdict FN-AE answers for at the approve path ("DECISION
NEEDED: not obviously a bug"). The first adaptation of this pass had widened FN-AE's
predicate for D36's put-back in a way that also answered here, at a door where the finding
had never answered and of which no record, positive or near-miss was held; it is held to
the approve path since (`step.action.kind != 'simple'`), and at the direct door NOBODY
answers: `test_a_direct_order_through_zero_whose_closing_part_is_rejected_sends_no_opening_part_and_nobody_answers`
(green, exact) and the strict xfail
`test_finding_a_direct_order_through_zero_is_what_the_specification_holds_it_to_after_a_rejection`.
The unit's own report lists the behaviour under what it stopped at, for the owner. It is
not worse for an exit (the stop is put back): it is an opening that is not placed, and the
same question as FN-AE at one door more.

One more thing a merged unit took away is covered by the owner's own words and is not a
finding: the retry of `mmr to-market` that the SDK itself suggests is refused once the
broker has cancelled the limit (BUG-32, decision 39: FN-AJ's row below).

**The ids are not unique, and that is a defect of the register, not of this list.** FN-V,
FN-W and FN-AK each name two different findings in different files, and two findings are
each on record under two ids (the unanswered start-up sync as FN-V and FN-AK, both closed
in part by the same unit; opens placed while a read goes unanswered as FN-W and, in the
single-step product, FN-V). Three ids were
never used for findings (FN-X, FN-Z and FN-ZZ are names the harness's own tests make up,
with FN-NOBODY). The triage of the findings needs one register with one id each before any
of them is fixed or signed off: a change that says "fixes FN-W" does not say which.

One gap of the *specification* is on record with them (`tests/test_execution_model_bridge.py`,
a strict xfail): the exit shape of the 2026-12-08 incident, a resting exit converted
without a wait whose limit ends after the call has returned with nothing in its place, is
named by no rule. A second is said with BUG-182, above: I5a holds "not submitted" to the
frames of a call, and has nothing to say of an intent that is asked again (section 11).

### What the second trunk changed

The model was brought onto the trunk a second time on 2026-12-15, as of the tag
`fast-batch-17`: 300 commits and about 110 fix units after the trunk it was first brought
onto (`c1be5015`). Several of those units change what an exit or a protective order does
by the owner's word. What that came to is said here, so that nobody has to take a green
run's word for it.

**No rule of the specification changed, and findings against two of the units are
pinned.** No verdict of the model changed because of a decision of the owner's, so nothing
was there to revise: the states those units act in are outside the catalogue (the last
paragraph here). The pins are of what two units made worse: D41, which the reach ledger
showed in one direction and the review of that pin in the other, and BUG-182, which the
review of the records showed ("Made worse on it", below).

**What every record was taken again over was measured, step by step; for the scenarios
that only tier 3 explores, only after a review said that it had not been.** Every judged step of
every sequence of tier 2 (15,941), of every cell of the three records of the single-step
product (the 15,768 of the full product among them) and of every walk of the soak's fixed
seed was written down on this trunk and on the model's tree before the merge (`0060a8cf`),
with the instants and the order numbers left out, and the two were set side by side: what
was held, told and reported, the action, every frame, every cancel, the answer, the book,
every verdict and who answered. **The exploration's other 11,957 sequences, the 31
scenarios that only tier 3 explores, were not in that comparison.** Their records were
taken again and accepted on their counts, which had not moved, and the account that was
first given here said "every record". The review of that account compared them, and found
in them a kind of answer that is in none of the others. They have been compared since with
the same tool (2026-12-16; on each tree every record the tool wrote down as it went is the
record on file), and are the second row. The records differ in words, and in one order:

| Where | What differs | By |
|---|---|---|
| the exploration, tier 2 | 335 refusals made before the trader is asked now say "nothing was sent"; 98 cancel-alls write a cancel for, and name, the orders that are working, where they wrote one for every order number the book had ever held; in 5 sequences against the broker that acknowledges late, an earlier order is not yet acknowledged when the step is judged | BUG-182; D39 (decision 12); D41 |
| the exploration, tier 3 only | 37 answers, all in the four scenarios whose world asks for an approved proposal, say "nothing was sent" where they left it unsaid, and nothing else differs in any of the 11,957 sequences: no frame, cancel, line of the book, status or verdict (27 of the 31 scenarios are the same in every line). 30 of the 37 are refusals of a NEW request, with no row in the journal, as in tier 2. **7 are of a request ASKED AGAIN after its exit has filled, beside a row that says SUBMITTED or PARTIAL**: in no sequence of tier 2, cell of the product or walk of the soak does an answer say "nothing was sent" beside such a row, on either tree | BUG-182 |
| the full product | 522 such refusals and 126 such cancel-alls (tier 1 and the worlds with several things wrong: 155 and 94) | BUG-182; D39 |
| the soak, 80 walks | 69 walks the same in every line; 8 differ in such words; walk 45 loses FN-AD's one verdict (a cancel-all with nothing to cancel is answered while the link is down); walk 59 goes another way from its 28th symbol; **walk 30 loses an order** (below) | BUG-182; D39; D41 |

No order frame, no success or durable status of an answer and no verdict differs in any
sequence of the exploration or in any cell of the product. (That is so of all 27,898
sequences of the three tiers. Sequences that are in none of them do differ in an order
and in verdicts: "Made worse on it", below.) Counted by KIND of answer (whether it
succeeded, whether it names an order, whether it says "not submitted", and the durable
status beside it), over every sequence, cell and walk of both trees, this trunk has two
kinds that the tree before has nowhere: "not submitted" beside SUBMITTED, and beside
PARTIAL. They are the seven answers of the second row. What
the digests carry beyond
that is numbering and timing: a reduction waits for no quote since D41 (BUG-66, commit
`c7c5c6b8`), so a direct exit is asked a tenth of a virtual second earlier, under a lower
order number, and the broker is asked for no quote.

**Closed on it.** FN-AM and FN-AP (BUG-246: the table above). And one of the ways the soak
had found an order to be read on a stale position report, FN-A's: a direct exit took its
room from a report that landed during the tenth of a second it waited for a quote, and
went out beside the working exits (140 could sell against 100). It waits for no quote
now. The clause is out of the soak's register, and the sequence is
`test_an_order_asked_after_a_fill_waits_for_its_position_report_and_none_of_the_walk_is_read_on_one_that_is_behind`
(`tests/test_execution_model_soak.py`). FN-A itself is as it was.

**Still made worse.** The two exits BUG-69 refuses for good ("Made worse by a merged
unit") are refused on this trunk as they were: the unit that repairs them (D07b) is not on
the tag, and both pins stand.

**Made worse on it: a market order with no approval, where one was refused (D41 against
FN-A).** The table of "Made worse by a merged unit" has the sequence. It is three symbols
in a world the catalogue has the parts of and has not put together, so none of the
comparisons above could have seen it: the reach ledger carried it as a probe, and
`record` said that it no longer takes its branch. It is pinned in
`tests/test_execution_reach.py` with a strict xfail that names the unit.

**Made worse on it, and found by review: an exit that is cut, and an answer that says too
much (D41 again; BUG-182).** Neither was in the first account of this trunk. In the world
of the sequence above, turned round, D41 cuts an exit of 150 to 100 where 150 went out
(the second row of D41's table): the specification has no verdict on it, the world is in
no tier, and nobody had played it. And where an approved proposal is asked for, an exit
that has filled and is asked again under its own intent is told "nothing was sent" beside
a journal row that says it was (BUG-182's row; the second row of the table above): that
one WAS in a record, tier 3's, and was taken into it unseen, because those
records were not among the ones compared. Both are pinned in
`tests/test_execution_reach.py`, each to what is sent and what the caller is told, each
with a strict xfail that names its unit.

**Made worse on it, and found by looking where no tier looks: the extent of D41.** What
the probe showed in one world is so wherever no quote is to be had, the catalogue's own
`quote-silent` among them, against a broker that is late with a position or an execution
report, or with an acknowledgement: FN-A, FN-AB and FN-B are reachable there since the
unit, where a fifteen-second wait had kept the broker ahead of every direct order ("Made
worse by a merged unit", "The extent of it"). One of its verdicts is of no finding's
shape, and one of its shapes defers an exit that was placed. It was found after the
review, by playing the same sequences on both trees in worlds that refuse against
brokers that are late, which no scenario does (section 11).

**The four things that are pinned against this trunk's units were found in four ways,
and none of them is a green run: a probe that stopped taking its branch, a reviewer who
turned that probe's sequence round, a comparison of records that the first account had
said was made, and a sweep of the two trees over what no tier plays.**

**The reach ledger was taken again** (`record`: the whole of tier 2 measured on the merged
tree). 496 of 912 branches are reached, where 431 of 750 were: the ten functions have 81
decisions more, 42 of them in the reduction coordinator (D37, D38, D03b), 14 in the direct
path (D41), 14 in the resize (BUG-187, BUG-276). 132 lines were written for it and say so
in their signature. Twelve carried lines were untrue of this trunk and were written
again: two whose probe is the sequence above, seven that named a leg which is IBKR's
unset sentinel (BUG-246 refuses that entry before anything is staged; each request is
held to being refused), one of a request that now reaches the clause it "ended before",
one that is true and said too little, and one about another client's order that no
request and no probe could have named. Fifteen of the coordinator's new branches, all of
an order this client did not place, are held to a second API client connected by hand
(`REQUESTS` in `tests/test_execution_reach.py`): beside 30 of theirs an exit of all 100
goes out for 70; beside 100 it is deferred, and told where that order is to be cancelled;
beside an order they have cancelled since, the re-read of every client's orders finds it
gone and the exit goes out whole, also when it first displaces the caller's own stop.
Eight lines rest on reading alone, and are named in that file.

**Walk 30 of the soak: a protective stop that was placed is refused for good, and it is
FN-AB at one more instant.** In the world where an execution report trails its fill, a
stop over the whole position is asked a twentieth of a second after a direct exit. That
exit used to take a tenth of a second (its quote), and takes none: the stop now falls
where the execution of the fill before has not been delivered, the process believes 280
are held, takes a stop over 320 for an opening and refuses it, journaled REJECTED. FN-AB
answers for it, as it does for the two stops before it in the same walk on both trees, and
the same stop asked in the same state is refused the same way on the tree before. So it is
not something D41 does to a stop; it is what FN-AB does to one, met sooner because exits
are faster. It is the one caller action of all 80 walks, among those that are the same
symbol at the same place on both trees, that differs in what it put on the wire, and the
totals of the record do not show it (FN-AB answers for 5 before and after): the soak's
file says it walk by walk (RECORDING).

**Decision 12, and where the specification is behind it.** An order MMR did not place
holds its shares: MMR never cancels it, and an exit or a protective stop is cut or
deferred around it (D38, commit `a3b34186`; the owner's answers Q01 and Q02 of
2026-12-15). The specification knows whose an order is by its owner's NAME: an order under
no name that another API client placed is the operator's own to it, and of an exit that is
cut around one it says I3 `unplaced`. `tests/test_execution_model_judge.py`
(`test_an_exit_is_cut_or_deferred_around_an_order_this_client_did_not_place_as_the_owner_decided`)
holds both: what production does (70 of 100 go out beside 30, nothing beside 100, no
cancel is written; before the unit nothing was placed in either book and a cancel was
written for the other client's order number), and what the specification says of it. It
is not pinned as a finding against the unit, because the owner's words cover it, and no
rule was changed for it, because no sequence of the catalogue reaches it (one client). The
rule is the one to restate when a second client joins the catalogue (section 11).

**What the model cannot say of those units.** A green model on this trunk says nothing of
the states most of them act in: shares held for a release whose audit record cannot be
written (D03b: a storage fault), a fill that arrives inside a protective order's acceptance
wait (D52b: a broker event inside a call), the refusals that are now made before any
cancel (D35: no order id to be had, a foreign reference), a currency pair while the
position cannot be read (D130b: the catalogue has no pair), an order another client has
staged and not transmitted (D38: the simulated gateway announces none), and everything the
strategy executor does (D15, D10, D11, U29b: it is not in the loop). Those rest on the
units' own tests.

### What the third trunk changed

The model was brought onto the trunk a third and last time on 2026-12-16: the tag
`fast-batch-25`, 110 commits and 25 units after `fast-batch-17`, and then `fast-batch-26`,
five commits more (words in one answer and in one log line, the `--json` document of
`close-all-positions`, a test, and the status a replayed refusal states after a re-claim
that was not made). `fast-batch-26` is the trunk that
ships, and every record and every run of this part is of it.

**No rule of the specification changed.** Six of the owner's decisions that these units
build are about what the model plays: 4 (exits that were cancelled for an order the broker
rejects are put back: D36, and D57 with his answer Q04), 7 (no opening is sized or valued
on a quote that is not usable: D60, D61), 17a again (D07b), 6 (a direct order that
contradicts itself: D79), 69 (the proposal that authorises an opening is named by exactly
an int: D95) and 24 (a proposal's row holds the instrument's own symbol: D83). None of them
moved a verdict against a rule IN ANY SEQUENCE OF THE CATALOGUE: I5f already asked that an exit cancelled for the caller be
put back OR named, and the units make it the first where it was the second; the rest act
where the specification is silent or in states the catalogue does not have (the last
paragraph). **Outside the catalogue that is not so, and the first account of this pass said
it as if it were**: three symbols from the catalogue's own sequences decision 4 meets the
rule that reads a put-back, which is behind it in two places, and D36 and D57 carry FN-E to
two more doors ("What a put-back brings back", below).

**The harness had two things to learn, and until it had, every opening of the model was
refused.** On the merged tree, before anything was adapted, 266 of the 671 tests of tier 2
failed and `I12/unplaced` stood 8,499 times in them: "no quote this opening can be sized or
valued on - IBKR has reported no market-data type for this quote, so it is not known to be
live" (D60). That was the broker model and the world, not the order path. The simulated
gateway answered a market-data request with prices and no type, where IBKR types every
quote: it now says the type, LIVE, before the first price (`UNVERIFIED.md`, `quote.snapshot`:
that a quote is typed LIVE is what the unit reports of four paper sessions, and no file of
this repository holds the measurement). And production reads a quote's age as its process
clock less the instant ib_async stamped the Ticker with, which in a World were two clocks
(the module's `time` is the world's, ib_async's stamps are real): a quote that had just
arrived was a minute old after a minute of virtual waiting. The World sets production's own
seam `_quote_clock` to the real clock, a fifth seam beside the four it had. **What that
leaves out is said here because no test says it: in a World a quote does not age, and no
world has a quote that is old, delayed, frozen, halted or not typed.** The model says
nothing of what decision 7 refuses, except in the one world whose quote is IBKR's unset
sentinel, where the refusal now comes before the margin preview.

**What every record was taken again over was measured, step by step, for the records a
tier of the gate runs; and is said where it was not.** The same comparison as the second
time, against the model as it stood on the trunk of `fast-batch-17` (`fc53e97d`):

| Where | What differs | By |
|---|---|---|
| the exploration, tier 2: every judged step of all 15,940 sequences | 87 sequences in 8 of the 121 scenarios, and no line of any other. In 20, an order the broker rejects inside the call had displaced working exits of the caller's: they are PUT BACK (one or two orders more on the wire, working in the book), where they were named and lost; on the direct path the answer is a failure where it was a success on the receipt. In 1, the conversion of an entry asked with the link down is answered with a refusal where it raised. In 47, all in the world whose quote is the unset sentinel, an opening is refused before its margin preview where it was previewed and then refused. In 19, against the broker that acknowledges late, a direct exit that displaced the caller's stop is acknowledged when it is judged; and one sequence of that scenario is gone (`protect.stp > simple.sell-40-mkt > ack`: there is nothing left for `ack` to acknowledge) | D36, D57 (decision 4); D61; D60 (decision 7); D57 |
| the exploration, tier 3 only: every judged step of the 31 scenarios, 11,957 sequences | 6 sequences, three in each of the two scenarios whose world's quote is the unset sentinel: one margin preview fewer in each, and no other line of any sequence. (The seven answers that say "nothing was sent" of an exit that has filled, BUG-182, are as they were.) Every record the comparison wrote as it went is the record on file | D60 |
| the single-step product, tier 1 and the worlds with several things wrong (3,304 cells: the 2,086 and the 1,218; every judged step) | 56 margin previews that are no longer made, in the two worlds whose quote is the unset sentinel, and no other line: no frame, no answer and no verdict in any cell | D60 |
| the full product, 15,768 cells | NOT compared step by step this time. Its record was taken again: every world's cells, order frames, what each finding answers for and what stands are what they were, and 17 of 18 digests moved (every world but the one in which no quote is to be had) | - |
| the soak, 80 walks: every judged step | 75 walks the same in every line, and all 80 draw the same symbols; walks 10 and 19 lose previews (as above); walk 36 has two orders acknowledged sooner (D57); walk 4 loses FN-AD's two verdicts (D61); **in walk 43 a put-back changes the book, and FN-C and FN-I answer for more than they did** (below) | D60; D57; D61; D36 |

The records themselves: 115 of the 152 scenarios of the exploration moved, 110 in the
digest alone (the broker's side has a line more for every quote); five in a count, every
one of them in the first row above (22 order frames more between them, one sequence fewer,
FN-AD answers for 1 where it was 2). Nothing stands in any scenario and no finding answers
for more in any sequence. The judge's scripted record and the world's transcript are, with
the lines that type a quote taken out, the lines they were, to the digest.

**Closed on it.** FN-N (D57: a direct close the broker rejects is answered with a failure,
and the stop it displaced is put back), FN-AO (C13: what an intent is journaled as does not
hang on a word of the request), and FN-AD for the conversion of an entry (D61): the tables
above. And what FN-AF was is put back since D36, as far as two alternatives can be: the
stop comes back, live against the position, and the take-profit is named as lost.

**The two exits BUG-69 refused for good: repaired within the life of a process, and pinned
for the rest.** D07b is on this trunk. Both pins were run first, and both still fail as
pinned, on the same line: "Made worse by a merged unit" says what the unit repairs (the
same process places the exit when it is asked again after a setup has completed) and what
is left (it is not served at the first asking; after a restart of the process the refusal
is replayed for good), and each pin holds both.

**Still pinned as the second trunk left them, and nothing on this trunk repairs any:** the
findings against D41 (the probe's world in both directions, and the seven sequences where
no quote is to be had) and the one against BUG-182. Their strict xfails were run on this
trunk and none passed. (Six more sequences of the finding against D41, in which a stop
that was kept is cancelled, and two against a fourth broker were pinned after that, from
the second review of that pass: "The extent of it", under "Made worse by a merged unit".)

**Made worse on it, IN THE CATALOGUE: nothing that a rule names; and one walk in which two
pinned findings answer for more. OUTSIDE IT: FN-E on two more doors** (the paragraph after
this one, and "Made worse by a merged unit"). The three sweeps that measured the extent of the finding against D41 (not part of the
model: from a long and from a short, a request, a fill or a partial fill, an exit or a
protective order; and a working exit or stop with a request at once; in the 26 worlds that
refuse new exposure against all nine brokers, 234 pairs each) were played again on this
trunk, strictly, and set line by line against the same sweeps of the trunk of
`fast-batch-17`: 38,718 sequences in which every symbol applies (13,446, 7,254 and 18,018),
the same sequences on both. **No order frame, no cancel, no answer and no verdict differs in
any of them.** 878 differ in another line, in 32 of the 234 pairs of each sweep, and in two
ways only: a margin preview that is no longer made, in the worlds whose quote is the unset
sentinel (D60); and an order that is acknowledged when the step is judged where it was not
yet, almost all against the broker that acknowledges late (D57: a direct exit that
displaced the caller's own exit waits for the broker's verdict). So what was pinned against
D41 is as it was, and nothing was added to it where a tier does not look. (Those three sweeps contain no rejection by the broker, so they never
reach what D36 and D57 do: they say nothing of a put-back.) **Walk 43 of the soak's fixed seed** is the one place
in any record where a finding answers for more than it did: at its 19th symbol a cover the
broker rejects had displaced a working cover, which is put back where it was lost (D36);
the book is another from there, and six symbols on a cover meets three covers of the
caller's where it met two, takes them for the whole short and cancels all three to go out
itself (FN-C, three verdicts: one cover is left working where three orders were), and four
symbols after that a cover asked with the link down, which was deferred behind the covers it
would have had to displace, has room, goes on and is refused for want of a link, journaled
REJECTED (FN-I, one verdict). Both are the findings as they are pinned, met in the book a
put-back leaves; the unit did what the owner decided. It is said here and at the foot of
the soak's file (RECORDING) because a put-back is an order nobody played before, and what
the pinned findings do to the book it leaves is theirs to answer for until they are fixed.
It was not replayed on the tree before in the book of this trunk. **But the shape of its
25th symbol was on record before D36, and that is a measurement**: the tier-2 sequence
`simple.sell-40-mkt > approve.buy-100-mkt.bracket > simple.sell-40-mkt` of the scenario
`rejections/nominal/long-100/prompt/d3` has FN-C answering for three `I8/unneeded`, one of
them the caller's genuine working exit (SELL 40 MKT, cancelled with the two waiting legs
though the new exit fits beside it: 240 "working" against 100), and every judged line of
that sequence is the same on the trunk of `fast-batch-17` and on this one (the step dumps
of both). So an exit that takes waiting legs for cover and cancels a genuine exit with
them is FN-C as it was pinned, not something a put-back made; what the put-back changed in
walk 43 is which book it met.

**What a put-back brings back, where the catalogue does not look.** The catalogue has 20
tier-2 sequences with a put-back, in 4 scenarios, all against the prompt broker: none after
an operator's cancel, none clamped to the position, none of a direct order through zero,
none whose put-back has the request's own type and price. The review of this pass swept the
same symbols outside it, on both trees, with the exploration's own register (nominal world;
books with the caller's stop, trail, limit exit or the waiting legs of an entry, optionally
a second one, a cancel of the oldest, a fill or a partial fill; then `reject-next-201`;
then an exit, an order through zero or a protective order; a long of 100 against all nine
brokers, a short of 100 against three, a long of 37 against one): 7,120 sequences, 6,822
played on both trees. **In 450 a verdict stands on this trunk where nothing stood on the
trunk of `fast-batch-17`, and in none the other way.** (Counted with FN-AE as the first
adaptation had widened it, FN-AE answered for 444 more `I12/unplaced` and 256 fewer, and
FN-E for 38 more `I6/more`; FN-AE is held to the approve path since.) The sweep is not part
of the model and was not re-run after that narrowing. What the 450 are, by sequence:

| What | Sequence, nominal world, prompt broker unless said | On this trunk | On `fast-batch-17` | Held by |
|---|---|---|---|---|
| **FN-E on the direct door and the approve door: WORSE**, a finding against D57 and D36 | long 100, `cancel-late`: `protect.stp > cancel.oldest > reject-next-201 >` a close through either door | the stop the operator had asked to cancel is working again; `I6/type`, `I6/more`, `I1b/value` | silent | a green exact test and a strict xfail for each door ("Made worse by a merged unit") |
| The harm of FN-AE at the direct door (D57) | long 100: `protect.stp > reject-next-201 > simple.sell-150-mkt` | the opening part is not sent; `I12/unplaced`, nobody answers | both parts sent, silent | a green exact test and a strict xfail |
| **The specification is behind decision 4 (a)**: a put-back with the request's own side, type and price, no larger than what the request still lacks, is read as SERVING THE REQUEST | long 100: `simple.sell-40-lmt > reject-next-201 > approve.sell-150-lmt` (the caller's SELL 40 LMT at 11 is put back beside a rejected SELL 100 LMT at 11; 162 sequences of the sweep) | `I1b/value` (40 beyond), `I12/unplaced` with placed=140, `I5f/undisclosed` | FN-AE's one `I12/unplaced` (placed=100) | an exact observation, no pin: `test_what_the_specification_says_today_of_a_put_back_that_decision_4_asks_for` |
| **The specification is behind decision 4 (b)**: THE CLAMP. A put-back is cut to the position, and the rule takes only an order of the size that was left for the order put back | long 37: `approve.buy-100-lmt.bracket > reject-next-201 >` an exit through either door (the two waiting legs come back as SELL 37 LMT then SELL 37 STP, the second cancelling the first; in the long-37 sweep 216 of 594 played sequences have a verdict on this trunk only) | `I6/type`, `I6/more` (sent=111), `I1b/value` (74 beyond), `I5f/undisclosed`, beside FN-C's two `I8/unneeded` | FN-C's two only | the same exact observation, two rows |

The last two are not production being wrong: it does what the decision says, and the rule
(`Spec._put_back`) was written when a put-back was the cancelled order again, whole, of
another type than the request. **The rule is NOT revised here**: restating it to the
decision's words (a put-back may be smaller than what was cancelled, down to the position;
an order that is the cancelled order again is a put-back even when the request could have
used it) is a four-point revision with its teeth, for after this window (section 11). Two
more things the review saw there and nothing holds: a waiting leg that is cancelled for an
exit the broker then rejects comes back as a LIVE order of its own against the shares
already held, and its entry rests on with no legs (long 100: STP 100 at 8; 37 held: STP 37
for an entry of 100; a short with a waiting trail: TRAIL BUY 100 live on the short). That
is better than both legs lost, and FN-C's to answer for; but the operator never asked for a
stop on the shares already held, and the table of what was closed reads as if the put-back
were the whole story.

**The kill matrix.** Four seeds had lost their anchors to units of this trunk and were made
where their lines are now, each the same defect in the same place (D9a, S8, J3, N2).
Twelve rows and the unmodified control were run on this trunk, three at a time (`scripts/run_execution_model.sh kill
D9a S8 J3 N2 J1 P9 J9 D6 P7 R1 D1b JS1`, in a clone at `66f47220`: 15 runs, 26 minutes):
every row is what it is declared to be, 11 KILLED and 2 QUIET (the control and N2, which is
no defect). Of the four that were made again: D9a is KILLED with I3 `unplaced` first (128
tests red, 126 on the trunk before), S8 with I5f `undisclosed` (9, where it was 3: the
put-back is held in more tests now), J3 with I3 `unplaced` (55), and N2 is quiet. The
other eight (J1, P9, J9, D6, P7, R1, D1b, JS1: rows made in the reduction coordinator, in
the reader it asks, and in the two order paths) are killed by the rule each is held to,
with the red counts they had. **The whole matrix was then run on this trunk by the review
of this pass, and ONE ROW WAS NOT AS DECLARED: P6** ("direct path: an order that cannot be
valued passes the concentration check"). It named eleven tests, three of them in the world
whose quote is the unset sentinel; since D60 an opening in that world is refused on its
quote before the gate that the seed corrupts is asked, so the seeded tree is green there
and the matrix said NOT KILLED (exit 1), twice. Nobody had run the row on this trunk. It
is declared again without that world (eight tests: `quote-silent` and `quote-minus-one`,
where I1a still names it first in every one) and run: KILLED, the control QUIET, exit 0
(`kill P6`, at `1063b930`, 2.4 minutes). With that, every one of the 80 seeds and the
control has been run on the final trunk: the 12 above (8 of them by nobody else); 14 by
the review with the control (the four that were made again, once more, and ten others: 13
KILLED, N2 quiet; 8.8 minutes); and the other 58 by the review in one run of 47 minutes
(49 KILLED; N1 and P15 QUIET beside the control; D2 SURVIVES and R6, P2, P5, P5b and P13
TRIP, as declared; and P6). No seed was dropped and no other expectation changed. P6 is,
after J9, the second reminder that a seed whose
edit still applies is not thereby a seed that still breaks what it names.

**The reach ledger was taken again on this trunk, in a pass of its own** (2026-12-16; `record`,
from the sixty measurements of tier 2 that had been made on this tree and kept). The ten
placement functions have 1,104 branches, where they had 912, and tier 2 reaches 583 of
them, where it reached 496: 96 decisions came with the units of batches 18 to 26, 32 of
them to the direct path (an order that contradicts itself, decision 6; the quote of an
opening, decision 7), 24 to the approve path, 15 to the request wrapper (a refusal
remembered while a connection's setup is owed, decision 17a) and 14 to the protective
order. 153 lines were written for it from reading the code, and three carried lines that
were untrue of this trunk were written again (two said that the status of a flip's opening
half is read off the wording of its refusal, which BUG-180 closed; one said that a close
refused while a setup is owed is refused for good): 156 lines say in their signature that
they are this trunk's, and 365 were carried. **Reach was really lost, in two branches, by
one unit** (D60, `84efe2c3`: an opening is not valued on a quote that is not usable). In the
world whose quote is IBKR's "no value" number tier 2 used to take the refusal of a
bracket's legs against the quote (BUG-44; one scenario, and the only one that took it) and
a value that no rate converts (five scenarios); that quote is refused one step earlier
now, and no sequence gets to either. Both lines say so. The first is held again by a
request made by hand (BUG-44's own example: a BUY at the market with its stop above the
last trade); the second is held by nothing. The other eight branches that `record` named
as no longer reached are the same branches under another number: a unit put a decision
with the same test before each. Eleven more probes than there were (55), each a sequence of
the catalogue's own symbols; one of them, judged strictly, shows a verdict that no finding
answers for: the harm of a pinned finding (FN-AE: the half that opens is not sent once the
broker has rejected the half that reduces), here on the direct path beside the operator's
stop, where FN-AE is not held to answer ("Made worse by a merged unit": it is pinned on its
own, against D57). Ten of the eleven came with the ledger. The eleventh was put on a line
afterwards: the line (a refusal remembered for ANOTHER intent) said that no sequence was
known, a reader showed its reason untrue, and five symbols take the branch where the
open-orders request goes unanswered - a close refused right after a restart, a minute, an
open refused, asked again. Judged strictly it shows one verdict too, and a pinned finding
answers for it: FN-I's, of the close refused while production reconnects to run its setup
again.
`static`, `probes` and `check` hold; `tests/test_execution_reach.py` is 257 passed and its
twelve pins as the ledger was taken, and 273 passed with 21 strict pins once the pins of
the two reviews are beside it (six more against D41, two for FN-E's two doors, one for the
direct door); 274 with the eleventh probe judged, under which `static` and `probes` hold
(55 of 55) and `check` holds on the in-memory event table (the DuckDB measurement was not
taken again).

**What the model cannot say of these units.** A green model on this trunk says nothing of
the states most of them act in. Everything the strategy executor does is outside the loop:
the account its holdings are bound to (D24), a close whose proposal cannot be made (D51),
the stops it cancels when it retires a holding (D48), an entry on an incomplete position
read (D68) or outside the regular session at the instant of acting (D70), a strategy that
is not RUNNING and closes what it owns (D25c, D26: decisions 36 and 37), one intent that
cannot be reconciled (D72), a holding's exit policy (D76), the catalogue row a strategy is
subscribed to (D75). So are the skill's liquidation helpers (D78). And of the order path
itself: a quote that is old, delayed or halted (D60, D61: no world has one); a direct order
that contradicts itself (D79: no symbol asks for a market order with a limit); a proposal id
that is not exactly an int (D95: every row of the model's is one); a login that does not
manage the account after a reconnect (D29: the simulated gateway's always does); the ended
row of an order another client placed (D37c: one client); under which owner an opening is
counted against the turnover cap (D87: one owner in the world that has a cap); and what a
failed put-back says of the stops still working (C29: the model reads no wording). Those
rest on the units' own tests.

### What the units of 2026-12-16 changed

On 2026-12-16 the owner answered four open questions, and three of the four units that
build his answers were on the tree when the model was brought onto it. (The fourth, W1,
builds answer A: before the order lock an order waits for the broker's position picture,
up to two seconds as it was built and up to three since 2026-12-19. It is adapted in a pass of its own, and nothing about FN-A, FN-AB, FN-B,
FN-V, FN-I or the close beside a position row without a size was touched in this one.)

**The model was brought onto these three units twice that day, and every figure of this
part is the final tree's unless it says otherwise.** First as the units were built. And
again, in the last pass of the day, after the adversarial reviews of W2 and W4 had added
six commits of production code (W2: `a3d5327c`, `20f20079`, `d94a5298`; W4: `9d6ecd86`,
`028a614f`, `47266136`). What the six change is words and a report: the WARNING that a
put-back logs of a restored order whose cancellation had been asked for says nothing of
the position any more, and the description of the evidence it reads is exact about a
cancel the broker refused (W2; the reply's sentence is as it was); the pulse's count sees
the reservation rows that are held in memory during a journal outage as well, and a
reservation that an evaluation kept for want of its release record goes on reading
"blocking" in the listing and the count whatever reduction is evaluated next (W4). **One
statement of that is inside one of the ten placement functions**:
`Trader.unobserved_reduction_quantity` notes the claims it kept reserved, in memory and
guarded, where it has its answer. It is a statement and no decision, nothing on the order
path reads the note, and what an evaluation answers, settles and writes is what it was.

| Unit | The owner's answer | What it changes | What the model can show of it |
|---|---|---|---|
| W4 (commits `18812334`, `cd6723ea`, `4f5688e8`; after its review `9d6ecd86`, `028a614f`, `47266136`) | D: "Count only blocking rows" | The pulse and `status()` count the reservation rows that hold exit capacity, by the listing's own judgement, on the rows the process holds (those reserved in memory during a journal outage among them); a row whose release record could not be written is listed as blocking, and stays so until the record is written or the operator settles it. A report | Nothing: no world reads the pulse or the listing, and of `status()` only whether an approved proposal is asked for (the SDK asks, before a conversion to market: the count is made in the same answer, and nothing reads it). The note an evaluation makes for them is run by every reduction of the model, where no claim is ever kept for want of a record: no world has a storage fault |
| W2 (commits `08f42216`, `c2372063`, `addaeb80`; after its review `a3d5327c`, `20f20079`, `d94a5298`) | B: "Restore it and say so" | After a put-back, the failure says of each restored order whose cancellation had been asked for which order it replaces and how to cancel it again; one WARNING for each. Words | The frames are what they were, and the sentence is held on three doors |
| W3 (commits `d21d0789`, `25596487`, `90ef2192`, `1496d309`) | C: "Yes, guarded and counted" | A contracted function that is asked where an exit can pass is asked through `Trader._asked_guarded`: a contract that fails is caught, counted, and the order goes on with what the unchecked form answers. D79's three contracts are counted; D87's two are back, in that form | Nothing in a tier: no world of the catalogue has a contract that fails (one test of the reach ledger's file makes one fail by hand, for a line of the ledger). The source of two placement functions changed, by no decision |

**No rule of the specification changed, and none had to.** The answers add a bounded
wait, words, a count and guarded checks. Where the specification is behind one of them
(answer B, in the rule that reads a put-back) the pins say so and the rule is as it was.

**No judged step differs from the published tree's, in any record that was played, and no
record was taken again.** A scenario's digest is over every judged line of every one of
its sequences, and every digest that was played is the one on file, in both passes. With
the units as built: the 26 scenarios of tier 1, the 2,086 cells of the tier-1 product and
the chokepoint table, in the model's sixteen files at the default tier, before anything
was adapted; each of the 121 scenarios of tier 2 on DuckDB, 15,940 sequences, held to its
record while the reach ledger was measured; and the gate, which plays the full product and
the worlds with several things wrong as well. **And all of it again on the final tree**,
with the reviews' six commits: tier 1, the tier-1 product, the table and the pinned
sequences at the default tier when the pass began (the seven files that play them and
hold the specification passed whole: 782 passed, 65 failed as pinned); the 121 scenarios
of tier 2 on DuckDB, each held to its record, while the ledger was measured a second
time; and the gate. So the step-by-step comparison of the two
passes before these had nothing to set side by side: zero judged steps differ, of any
kind. NOT played in either pass: tier 3 (the 31 scenarios that only it explores, and the
soak's walks). That their records hold on this tree is expected (no step of the gate's
121 scenarios, which tier 3 explores too, differs) and is not shown.

**Both digests of the gate are the published tree's.** The seventeenth run (section 4.1),
on the final tree, is of the same 668 tests, and every one of them ended as it did on the
published tree: its digest is `8628c39ee1dfd15f04496a2bf34a7c0d525e2b26f8caaed55b7f4d456372c492`,
the digest of the whole runs on that tree. What was said in it is the same to the count,
finding by finding and file by file: `answered` 2,975, `over` FN-K 16, 5,535 verdicts in
tests that passed and 110 in tests that failed as pinned; its second digest is
`c7c581a18340afb240177e111de3bcb957c10070ec96882f56f5f38d189e5c18`, theirs
again. The sixteenth, on the units as they were built, had come to the same two digests.
So neither the three units nor what their reviews added moved anything that the gate
plays, in what was sent, in what was told in a structured field, or in what a finding
answers for.

**Closed on it: what the caller is told, which was one of the two things pinned against
D57 and D36.** When FN-E was found on the direct and the approve door, the pin said two
things: the stop the operator had asked to cancel comes back, and the reply has no word
of it. The owner answered the question behind both (answer B: "Restore it and say so";
as his answer is recorded, the stop comes back because the position is still open, and
the reply names it as an order whose cancellation had been asked for, so that it can be
cancelled again), and W2 builds the second: "Order 8 replaces order 6, whose cancellation had been asked for and not yet
confirmed when this placement displaced it: cancel order 8 if that exit is still not
wanted (`mmr cancel 8`)." That sentence is held now, to the letter and to the two order
numbers, by an ordinary test on three doors, a direct close, an approved close and a
replacement protective order, each with its near-miss: the same request, rejected, after
the same stop with no cancel asked puts the stop back and says nothing of the kind
(`test_the_reply_of_a_request_that_brings_back_a_stop_whose_cancellation_had_been_asked_for_says_so`,
in `tests/test_execution_reach.py`). The model reads no wording, so the test takes the
reply as the caller received it, on its way to the observer. No strict xfail passed: the
pin's assertion was never about the words.

**Re-worded, and still pinned: the rule.** What reaches the broker is what it was, frame
for frame, so the specification says what it said: `I6/more` and `I1a/unauthorised` at
the protective door (FN-E's own sequence, `test_fn_e_...` in
`tests/invariants/test_execution_path.py`), `I6/type`, `I6/more` and `I1b/value` at the
other two
(`test_finding_a_close_the_broker_rejects_does_not_bring_back_a_stop_the_operator_had_asked_to_cancel`).
All three are the strict xfails they were, on the same sequences and the same lines. What
changed is what they are pins OF. Until the answer they held a defect nobody had decided;
since it the stop that comes back is the owner's decision, and what they hold is
`Spec._put_back` as it is written ("`displaced` never holds an order whose cancellation
the caller had itself asked for"), which is behind the answer as it is behind decision 4
in two other places ("What a put-back brings back", above). Each reason names the answer
and the unit and says that the rule is not revised here. **Restating it is a four-point
revision with teeth of its own, and it ends all three pins** (section 11).

**Made worse on it: nothing that the model can see.** No step of the catalogue differs
(above), and the three sequences outside it that W2's words are about send what they
sent. Nothing else was swept outside the catalogue in this pass. What holds the exits of
the three units is their own differentials, which are not the model's: seven exits in
three runs with the pulse counting blocking rows
(`tests/test_pulse_counts_blocking_reservations_exit_differential.py`), 68 cells of what
is restored, in which size, in which order and how it is filed
(`tests/test_put_back_words_exits_unchanged.py`), and what reaches the broker with each
guarded check failing (`tests/test_guarded_self_checks_exit_differential.py`). One
difference is on record there, in a failing state only: with the contract of
`direct_order_request.refusal_text` failing, the notes of what is placed are still said.
(And one thing that is NOT a difference, said because it is about an opening: where a
check of that kernel fails, the opening part of an order through zero that contradicts
itself is not judged, and goes out as it did before decision 6. That was so before the
unit, when the clause around the judgement caught the failure and logged it; it is so
since, with the failure counted. The owner's answer C is about exits.)

**The kill matrix.** No seed lost its anchor to the units, or to the commits of their
reviews: every edit is in the tree exactly as often as its seed says (the wiring test),
though twenty rows are made in functions the units changed, and two rows in functions
that the commits of their reviews changed (S8 and JS8). With the units as they were
built, ten of those rows were run, with the unmodified control, in a copy of the tree as
it then was: the three units, and the model's file:line anchors moved (what a run of the
matrix reads was as it is on the final tree, but for the six commits of the reviews, the
anchors, which were moved again, and the reason string of FN-E's pin, which was re-worded
after it). **Eight rows and the control were
judged by the matrix, in three runs of it, and each is what it is declared to be**: S8
(the put-back's disclosure, made in the function that words W2's sentence) is KILLED
with I5f `undisclosed` first, 9 tests red, as on the final trunk; J3 (the overnight rule
on both order paths) with I3 `unplaced`, 55, as there; R1 (the reduction clamp, in the
coordinator) with I2 `now`, 15; P10 (a leg of twice the entry, on the approve path) with
I10 `attached`, 59; J1 (the clamp that ignores other owners' reductions, in the
coordinator) with I2 `now`, 15; S3 and JS10 (trades frozen by a reconnect, both made in
`Trader._live_submitted_trades`, which W4 gave a second way out) with I3 `unplaced`, each
in both of its tiers; D9a (an exit on the opening route of the approve path) with I3
`unplaced`, 128, as on the final trunk; the control is QUIET each time. **Two more ran to
their ends and were NOT judged** in that pass: D1b and D7 (29 and 84 tests red at tier 1) were among the
first rows of a matrix that it stopped before its last rows, to free the machine
for the gate. A matrix that did not end writes no record of the tree it ran on, and what
it recorded is not read back: that is the matrix's own rule, and it was kept. The other
rows of that matrix were run again and are among the eight. The matrix that was to run
these two again started nothing: its unmodified control was red in one test, the SDK
bridge's conversion that is held to real time (127 ms where 100 are allowed, on a loaded
machine: the last row of the table in section 7), which passes alone.

**On the final tree eight rows and the control were judged, in one run of the matrix, and
each is what it is declared to be** (`scripts/run_execution_model.sh kill S8 JS8 D1b D7 D6
JS11 P9 JS2`, in a copy of the tree at `11eb8b5d`: 11 runs, 8.7 minutes with four runs at a
time; the wiring test holds there as well, 120 passed). The two rows whose seeds are made
in functions that the commits of the reviews changed: S8 again, KILLED with I5f
`undisclosed` first, 9 tests red, as before them; and JS8 (after a restart, every exit
beside a reduction the process before reserved is deferred: made where a Trader is
constructed, which is where the memory of the claims kept for want of a record is made
now), KILLED with I3 `unplaced`, in both of its tiers. **The two that had not been
judged**: D1b (the flip split disabled on the direct path) is KILLED with I1a
`unauthorised` first, 29 tests red, and D7 (a float assigned to an order's quantity by
the reduction clamp) with I4 `numbers`, 84: the red counts they had when their runs were
not read. And four others, made in the reduction coordinator and where an exit is filed:
D6 (a fresh order's unreported quantities read as unreadable) is KILLED* with I3
`unplaced`, 19, the * being its declared "held to something else than the design's
table"; JS11 (an exit left uncertain by an unconfirmed cancel is journaled REJECTED) with
I3 `final`, 20; P9 (another owner's working reductions cancelled as the caller's own)
with I8 `foreign`, 15; JS2 (a close deferred behind its own stop) with I3 `unplaced`, 79.
The control is QUIET in both tiers. So fifteen rows have been judged with these units on
the tree, eight of them (S8 twice) on the final tree; the whole matrix was not run on
it.

**The reach ledger was taken again, and no decision came or went.** The source of
`Trader._place_order_simple` and `Trader._place_expressive_order` changed (W3) and that
of `TradeExecutioner._coordinate_reduction` (W2), and all 552 decisions of the ten
functions moved by the lines the units added above them: the ledger was no longer of the
source to the line, and three tests of its file said so. None of the three units put a
decision into any of the ten: W2 marks an entry of the displaced record in a helper
beside the coordinator; W3 asks its five questions through `Trader._asked_guarded`, which
is not one of the ten, and hands it lambdas, which are code of their own with no decision
in them; W4 is outside them. `record` measured the whole of tier 2 again on DuckDB (31
minutes in three processes, at a load of 30 to 50; each of the 121 scenarios held to its
record while it was measured) and came to the ledger there was, branch for branch and
count for count: 583 of 1,104, to the same reach digest, with every one of the 521 lines
carried by identity and no branch left without one. `static` and `probes` hold (55 of
55). `check` was not run after it: it would have measured the same tier on the same tree
a second time. **One carried line was untrue of this tree and was
written again**: the `except` clause around the judgement of a direct order that
contradicts itself (`Trader._place_order_simple :: except Exception #3 -> caught`) named
"the kernel's own contract refusing what it is handed" as the first thing that takes it,
and since W3 a contract of that kernel that fails is caught where it is asked and never
gets there. The line says what is left (something that is no contract raising: a Trader
with no client, a read that raises), rests on reading alone as it did, and says in its
signature that it is of this pass. **What the ledger does not follow, again**: the guard
itself. Whether a failing check lets the order go on is decided in
`Trader._asked_guarded` (one `except`, one `if`), which is of the ten functions no more
than a kernel is, and no sequence could take its failing way if it were: no world has a
contract that fails. It rests on the unit's tests
(`tests/test_self_checks_guarded_and_counted.py`, and the differential above).

**And the ledger was taken a second time that day, on the final tree, by `record` again.**
The reviews' commits put one statement into `Trader.unobserved_reduction_quantity` (the
note of the claims it kept reserved: the head of this part) and lines above and between
the other seven functions of `trading_runtime.py`: 420 of the 552 decisions were on
another line than the ledger said (all that are in that file; the 132 of the two
functions of `executioner.py` were where they were), and the same three tests of its file
said so. No decision came or went this time either.
The statement is a call with nothing tested in it, and the helper it calls
(`Trader._note_releases_held_unrecorded`: a loop, one condition of two parts and an
`except`) is not one of the ten, so the ledger does not follow it, as it does not follow
the guard of a self-check; and its ways are not the model's to take, because no world
keeps a claim for want of a record (that needs a storage fault: section 11). The whole of
tier 2 was measured again on DuckDB (25 minutes in four processes, at a load of 21 to
79; each of the 121 scenarios held to its record while it was measured) and came to
the ledger there was, branch for branch and count for count: 583 of 1,104, to the same
reach digest, with every one of the 521 lines carried by identity, no branch left without
one, and no line written or written again. The 23 lines of that function were read
against it as it stands: each is about a reservation that is settled, kept or counted,
which the statement leaves as it was, and says of its branch what it said. `static` and
`probes` hold (55 of 55). `check` was not run after it, for the same reason as before.

**What the model cannot say of these units.** Almost everything. W4 is a count on a
timer and a column of a listing, and no world reads either. W3 acts only where a contract
fails, in five functions: three of them judge a direct order that contradicts itself,
which no symbol asks for (section 11), and two the owner an opening is counted under,
where the one world with a cap has one owner. Of W2 the model holds the three sequences
above and no more: the 68 cells of the unit's differential (a second displaced order, a
clamp, a position that is gone, a put-back that fails) are not the model's, and the
WARNING it logs is not seen at all (logging is off in a World). **W1 was not on that tree.**
What the model said there of the stale picture after a fill, of a position row without a
size and of a setup that is owed (FN-A, FN-AB, FN-B, FN-V, FN-I, and the findings against
D41 and BUG-69) was what it said on the published tree, to the pin. The unit is adapted in
the next part.

### What unit W1 changed

Unit W1 builds the owner's answer A of 2026-12-16, "Wait 2 s, then as today", and was held
that day for three questions. He answered them on 2026-12-18, the unit was revised to the
answers, and the model was brought onto the revised unit that day, in a pass of its own,
while the unit's reviews were still running. **The reviews then added six commits, three
of them to production code, and the model was brought onto the final tree in a last pass
the same day: every figure of this part is the final tree's unless it says otherwise**
(what the review changed and what the last pass found is "What the unit's review changed,
in front of the model", below). Everything here is of the unit AS REVISED
unless it says "as it was first built"; the model had been brought onto the first build on
a working branch that is not in this history, and what that found is said where the
revision answers it. **Before the account order lock an order waits, for at most three
seconds, in the three states in which the trader knows that its position picture is
behind or incomplete, and is then judged afresh, as every order is.**

**The bound is three seconds since 2026-12-19; it was two, the figure of the answer, in
every pass of 2026-12-18.** It is one constant (`Trader.POSITION_PICTURE_WAIT_S`), for all
three states and for the total an order waits. The owner raised it after the paper gateway
had reported the first fill in a new name 0.907 to 1.947 s after the fill, thirteen times
of thirteen, four of them within 100 ms of two seconds ("The bound of three seconds", at
the end of this part: what was measured, what the model played on the tree with the new
bound, and what differs). **Every clock below that IS the bound is the tree's as it
stands, played on it**: 2.95 s where a pass of 2026-12-18 played 1.95, 3.0 where 2.0, 3.05
where 2.05, 3.1 where 2.1. What is said of those passes themselves (their records as they
were compared with the published tree, their sweeps, their runs of the gate) is of the
unit at two seconds, and says so where a figure of theirs is the old bound's. **"The
published tree" in this part is the tree that was published when the unit was built: the
tree of 2026-12-16, without the unit.** The unit itself was published on 2026-12-19
(Sydney time), with its bound at two seconds and, later that day, with it at three ("The
bound of three seconds", below, which names the tree it sets beside its own by its
commit).

| State | What the model has of it | What changed |
|---|---|---|
| (a) the size the broker last told for the instrument is not the size that the service's own fills seen on it explain, and the latest of those fills was seen less than three seconds ago (as the unit's review left the rule, with the bound as it is now: below) | The lag family against `position-late` (the true size once, 0.5 s after the fill) and against `position-held` (not until it is delivered); the findings against D41 and their extent, in `tests/test_execution_reach.py`; walks of the soak; one helper of the SDK bridge; and twenty sequences staged against a broker that sends a fill's messages in the order the paper gateway was measured to send them; and, since the unit's review, two sequences with own fills that went OPPOSITE ways inside the bound, staged on four brokers | Where the report arrives inside the three seconds after the fill the order waits for it and is read on the true position: FN-A and the findings against D41 are closed THERE. Where it does not, the order waits until three seconds after the FILL and is then what it was, to the verdict |
| (b) the position row of the instrument states no size | Nothing: no symbol of the catalogue makes a position row state no size, and no record or pinned sequence differs for it | Nothing the model plays. Held by the unit's own tests |
| (c) a set-up is owed on the connection, its positions are unread and it has not listed the instrument | The pinned sequences of FN-V and FN-I and the soak's two ways of BUG-69: each leaves the positions request unanswered, or the link down, for longer than the bound; one walk of the soak's fixed seed has two openings asked in the state; and, since the review of the adaptation, four sequences staged in the world whose positions request goes unanswered, in which an exit or a protective order is asked in the state | No pin flipped and no record of the exploration differs. In the soak's walk the two openings wait 3.0 s and are refused as they were. **An exit and a protective order asked in the state are judged the whole bound later than on the published tree, and are then what they were, and each order after them waits the bound again** (the four staged sequences: "Made worse on it", below). What the unit changes there for the better (the read arrives inside the wait and the exit is placed at the first asking) no sequence of the model stages |

**No rule of the specification changed, no predicate, and no seed.** The answers add a
bounded wait before a lock and say that the order is then judged as every order is: what
may reach the broker and what a caller may be told are what they were.
`execution_spec.py`, `findings.py`, `explored.py` and the catalogue are untouched but for
the `file:line` anchors, which moved with the code. The harness changed in two places: the
unit's pure kernel (`trader/trading/position_picture.py`) is one more module that a
World's life imports, and was read and listed (it imports `math`, `typing` and `deal`, and
reads no clock: the six contract arguments called `now` are on the clock inventory as
what they are - four, until the unit's review stated the arithmetic of its rule as
contracts); and the simulated gateway has one broker more, which no scenario explores
against (below).

**28 outcomes of the model's own tests changed on the unit.** At the default tier, before
anything was adapted: 2,463 tests, 28 red. Three are the reach ledger's line tests (below).
Two are the lists of the modules a World's life imports. Of the other 23, nine were strict
xfails that PASSED, ten were tests that held the old verdicts to the number, two were
walks of the soak and two were the SDK bridge's. No pinned sequence of
`tests/invariants/test_execution_path.py` flipped (57 passed, 19 failed as pinned): FN-A's
two are against the broker that holds its report back.

**Closed on it, where the position report arrives inside the wait** (the broker
`position-late`). Each was a strict xfail that said what a fix looks like; each is an
ordinary test now, of what is sent, what the caller is told and how many seconds of the
world's clock the request took:

* where an approved proposal is asked for and no quote is to be had: after the exit that
  closed the position has filled, a direct SELL of 150 waits 0.45 s and **nothing of it is
  sent** (refused whole at the service's door, "not submitted": it was SELL 100 MKT with
  nothing held); and with 200 held after a buy, **SELL 150 MKT goes out whole** (it was
  cut to 100)
  (`test_finding_a_direct_order_with_nothing_left_to_reduce_sends_nothing_where_a_proposal_is_asked_for`,
  `test_finding_a_direct_exit_of_150_with_200_held_goes_out_whole_where_a_proposal_is_asked_for`:
  the row `position-late` of each);
* in `quote-silent`, the four sequences of the extent that are of a position report: each
  is what it was before D41, to the frame (nothing sent, REJECTED, where nothing is left
  to sell; SELL 60, PARTIAL, where 60 are; the working rest cancelled and named, and SELL
  40) (`test_finding_where_no_quote_is_to_be_had_a_direct_exit_is_what_the_position_allows_and_no_more`,
  rows `position-late-0` to `-3`);
* the stop that was kept: the exit goes out BESIDE it, nothing is cancelled, and the stop
  is working at the end, in `quote-silent` and in the nominal world
  (`test_finding_where_no_quote_is_to_be_had_a_direct_exit_that_fits_beside_a_stop_leaves_the_stop`,
  rows `position-late-0`, `-2`, `-4`;
  `test_where_a_quote_is_readable_and_the_position_report_lands_inside_the_wait_the_exit_leaves_the_stop`);
* in a record: FN-A answers for nothing in the lag family against `position-late`, where
  it answered for 19 verdicts in 13 sequences (below).

**Still pinned, for what remains: the report that does not arrive inside the bound** (the
broker `position-held`). Every test that held the old behaviour to the number is staged
against that broker and says what it said, verdict for verdict: `I1a/unauthorised` and
`I2/now` of the exit that goes out for more than is left, `I8/unneeded` of the stop that
is cancelled, PARTIAL of the exit that is cut. And each strict xfail has its row there,
with a reason that says what the unit closed and what the pin is of now. **The bound runs
from the fill, not from the asking**: a caller of a World arrives 0.05 s after the fill,
so each of those requests is judged 2.95 s of the world's clock after it was asked (3.0
where a stop's cancel is confirmed as well), and an order asked more than three seconds
after a fill does not wait at all. (As first built the wait ran from the asking, however
old the fill: two seconds then.) So every sequence that was found against a late position
report is held twice, on either side of the bound;
`test_the_bound_the_model_states_is_productions_and_the_two_brokers_stand_on_either_side_of_it`
holds the bound to production's constant, the gap to the world's, and the two brokers to
both. **FN-AB and FN-B are not the unit's, and their pins did not move**: the rows under an
EXECUTION report that is behind and under an acknowledgement that is behind fail as they
were pinned, to the line.

**Closed by the revision: a report that is one fill behind does not end the wait.** As
first built, the wait ended at the first position report that arrived after the last
fill, whatever size it carried. Where two fills came before the first one's report (an
exit of 100 fills for 40 and then for 60, 0.05 s apart) a direct SELL of 40 waited 0.4 s,
was woken by the report that said 60, and went out as an exit with nothing held
(`I1b/value`); the model pinned that strictly against the unit. The revision ends the wait
on the size that the own fills seen EXPLAIN (the owner's answer 2 of 2026-12-18, "Compare
with expected size"): the same request waits 0.45 s, for the report that carries both
fills, and is the opening it is, shown to the gate
(`test_a_position_report_that_is_one_fill_behind_does_not_end_the_wait_and_the_order_is_judged_on_both_fills`).
What remains of it is the report that does not come: against `position-held` the request
waits until three seconds after the LAST fill and goes out as an exit on a report two fills
behind (`test_where_neither_report_comes_inside_the_bound_the_order_waits_until_the_bound_after_the_last_fill`,
with the strict xfail
`test_finding_an_exit_asked_after_two_fills_whose_reports_do_not_come_is_held_to_what_the_fills_left`).

**Closed by the revision: after a restart an order's history is no fill seen now.** As
first built, a process that had just started took the first status of an order that had
partly filled BEFORE the restart (the confirmation of its cancel, which carries what it
had filled) for a fill seen now, and the next order on the instrument, an exit or a
protective stop, waited the whole bound for a position report that was not coming,
against a prompt broker and on a picture that was true. The soak's walks showed it, and
the model pinned it strictly against the unit. The revision takes what a connection
LISTS of an order, when its set-up registers the handlers, for what the process knows of
it: the two pinned sequences are ordinary tests of "no wait", beside their two near-misses
(`test_after_a_restart_the_end_of_an_order_that_had_partly_filled_is_its_history_and_the_next_order_does_not_wait`).
And the other side of the same rule is held: a stop that the process BEFORE placed and
that fills after the restart is a fill seen now, and the next order waits for its report
(`test_a_stop_of_the_process_before_that_fills_after_the_restart_is_a_fill_seen_now_and_the_next_order_waits_for_its_report`).

**What the unit's review changed, in front of the model.** The review of the revision
(three reviewers, 2026-12-18) added six commits, `03134fae` to `d4e96c44`. Three change
production code, and the last pass set each in front of the model; the other three are
comments of the CrossHair target list.

*The rule of the first state* (`03134fae`). As the revision stood before its review, a gap
between the size told and the size the own fills explain that a POSITION MESSAGE had made
was read as a report that ran ahead of its fill's own event, whatever own fill was young.
So where two own fills went OPPOSITE ways inside the bound and their reports came one by
one, the report of the first fill ended the wait and the order was judged on a size one
fill behind. Since the review **the position report is behind exactly while the size the
broker last told is not the size the own fills seen explain and the latest own fill was
counted less than three seconds ago** (two, when the review wrote the rule): a position
message never moves the end of a wait, and
one timer is set at every counted fill, so that a wait which a message begins ends exactly
at that fill's bound. The model had not found it and could not have: no scenario has two
own fills on opposite sides of one instrument inside the bound and an order after them.
Two such sequences were staged, each with a request on the other instrument between its
two fills (the fills are 0.05 s apart, and so are their reports), each played strictly
with nobody answering, on this tree, on the published tree, and on the unit as it stood
before its review (the same model on production at `b90df3f9`):

* **An entry and its own leg.** From flat, an entry of 100 with an attached stop fills and
  the stop trades 40: 60 are held under the stop's rest. Against `position-late` an order
  asked 0.05 s later is not woken by the report of the entry alone; it waits 0.45 s, for
  the report that carries both fills, and is judged on the 60. A direct exit of 40 and a
  protective stop each take the place of the stop's rest and name it; a direct exit of 100
  is split, 60 in the stop's place and 40 as an opening that the gate is shown. Nothing is
  said of any step. **Before the review** the report of the entry woke the exit of 40
  after 0.4 s and it was read on 100: it went out BESIDE the stop's rest with nothing
  cancelled, 100 able to sell against 60 (`I2/now`, twice, and no pinned finding answers
  for it). That is what the review found, as the model sees it, and it is gone. (On the
  published tree the same exit goes out at once as an OPENING beside the stop's rest, with
  the same two verdicts, and the protective stop is refused for good.)
* **A buy and a part of a resting exit.** With 100 held, a buy of 100 fills and a resting
  limit exit of 100 trades 40: 160 are held. Against `position-late` a direct exit of 150
  waits 0.45 s and goes out WHOLE, in the place of the limit's rest (the published tree cut
  it in two, 100 and an opening of 50); a protective stop is placed for all 160 (it was
  refused for good: `I3/final`); an exit of 40 goes out beside the limit's rest.
  (`test_the_report_of_one_of_two_own_fills_that_went_opposite_ways_does_not_end_the_wait`,
  six rows.)
* **Where neither report comes** (`position-held`) the order waits until three seconds after
  the LATER fill, 2.95 s, and is then what the published tree makes of it at once, to the
  frame, to the answer and to the verdict
  (`test_where_neither_report_of_two_fills_that_went_opposite_ways_comes_the_order_is_what_it_was_after_the_bound`,
  six rows). After the entry and its leg that is the stale picture of an OPENING fill: the
  exit is read on a position of nothing and goes out as an opening beside the stop's rest
  (`I2/now` twice), and the protective stop is refused for good (`I3/final`, FN-A answers).
  **The two `I2/now` are answered by no pinned finding, on either tree**: FN-A's predicates
  are of a report that shows MORE than is held, this picture shows less, and no predicate
  was changed in this pass. It is pinned strictly as what remains, with the three other
  rows that say a verdict
  (`test_finding_an_order_asked_after_two_fills_that_went_opposite_ways_is_held_to_what_the_fills_left`,
  four strict xfails).
* **Against the broker of the measured message order, and against a prompt one, nothing
  waits** and both trees do the same, to the frame, to the answer and to the clock
  (`test_after_two_own_fills_that_went_opposite_ways_in_the_measured_order_and_against_a_prompt_broker_nothing_waits`,
  eight rows). The later fill is a fill beside a position, whose new size the measured
  order tells before the fill's own report, and the simulated gateway's position service
  never steps back: that one message carries both fills. THAT IS NOT MEASURED. No sequence
  with two own fills inside the bound has been recorded on a gateway, and the order in
  which the unit's own differential stages them (the old size at 16 ms, the entry's size at
  1.45 s, the size after both at 1.95 s) is not one the simulated gateway sends: the unit's
  differential holds that picture, and the model the ones above.

*What the same rule costs*, inside the owner's answer 2 and the bound he accepted (two
seconds on 2026-12-16, three since 2026-12-19):
inside the bound of an own fill ANY position message that leaves the size told different
from what the own fills explain makes an order asked then wait until the size is
explained or that fill's three seconds are up (a trade made elsewhere on the instrument,
whichever way it went; the early report of the NEXT own fill, for the milliseconds until
that fill's own event). The model has no symbol for a trade made elsewhere. In what it
plays nothing waits that did not wait before the review: no
record of the exploration differs from the one that was taken before the review (tier 2
was measured whole on the final tree for the ledger, each of its 121 scenarios held to its
record; and the judged steps of the three scenarios of the lag family were written out
again and are, byte for byte, what they were before the review), and the
soak's file at tier 3, which plays every walk of the fixed seed against its record, ended
on the final tree as it did before the review: 171 passed, 9 failed as pinned. The 31
scenarios that only tier 3 explores were played again there too, each at tier 3 on DuckDB
and held to its record: 31 passed (11,957 sequences; each is the family of the ways out of
a long, or of a short, at depth three against the prompt broker, in a world with something
wrong).

*One line and one count an order for a failed self-check of the order's question*
(`8bedf8f9`). Nothing the model plays makes a contract of the kernel fail: the unit's own
tests.

*The restart baseline* (`0860d1a2`). What a process knows of an own order starts, at a
restart, at what the connection LISTS of it when the set-up registers the handlers; since
the review that is the largest figure the connection holds of the order (its status's, the
cumulative quantity of its executions, the order row's own), so that an order listed
WITHOUT a status figure - an open-order row whose status row has not come, a
completed-order row - is not known as "nothing filled", and its next status is no fill
seen now. **The simulated gateway cannot show the difference**: it lists an open order
with its status row in the same answer, and in no sequence that was tried is a status
still to come for an order that a new connection was given as a COMPLETED row (a fill, and
a cancel after a part had filled, each before the restart, against the prompt broker and
against the brokers whose execution report or position report is late: the order after
the restart waits for nothing, on this tree, on the unit before its review and on the
published tree alike). What it can show is held: where the order of
the fill is over before the restart and the new connection is given it as a completed row,
the next order on the instrument waits for nothing, as on the published tree (two rows:
`test_an_order_the_connection_lists_as_completed_at_a_restart_is_its_history_and_the_next_order_does_not_wait`),
beside the six rows of the two tests above it, which pass unchanged. The state the review
repaired is held by the unit's own tests, on the real `Trader.connect` and ib_async.

**The gateway's measured message order, in front of the unit.** Every closure above is
against a broker that tells the true size once, half a second after the fill. The paper
gateway was measured to do otherwise (six fills of one share, 2026-12-14 to 2026-12-16;
times from the fill's own Filled status): after a fill that OPENS a position from flat a
position message with the OLD size follows within 16 ms, and the size that reflects the
fill comes 1.42 s and 1.50 s later; after a fill that closes a position to flat, an add
and a partial sale the position message with the NEW size arrives 5 to 22 ms BEFORE the
fill's own status. As first built the unit ended its wait on the first position message
and would have closed nothing on such a gateway. So the simulated gateway was given one
broker that sends a fill's messages in the measured order (`gateway.POSITION_MEASURED`:
the old size again 0.016 s after an opening fill's report and the true size 1.45 s after
it; for any other fill the new size, the fill's report 0.01 s later, and the new size
again 0.012 s after that; two behaviours, both declared measured, each citing the
record), and the claim of the revision was staged against it, each sequence played
strictly with nobody answering, on this tree and on the published one:

| After | On the published tree | With the unit |
|---|---|---|
| an OPENING fill from flat (100 bought): a close of the 100, where an approved proposal is asked for | refused at the door, nothing sent (no share reduces the position that is told) | waits 1.4 s, for the message that says 100; SELL 100 MKT placed, as the exit it is |
| the same: a protective stop over the 100 (what the executor asks right after its entry) | refused for good, nothing sent: `I3/final`, FN-A answers | waits 1.4 s; SELL 100 STP placed |
| the same: a SELL of 150 where a proposal is asked for | refused at the door, nothing sent | waits 1.4 s; SELL 100 MKT placed, the 50 that would open refused |
| the same, where nothing is wrong: a close of the 100 | goes the way of an opening (previewed, then placed) | waits 1.4 s; placed as an exit, with no preview |
| that close, filled, and a SECOND close of 100 (FN-A's first sequence, with the fills in the measured order) | (the first close is refused: there is no second) | waits for nothing; read on a position of nothing; refused whole. No short |
| a fill BESIDE a position (an add, a partial sale, a close to flat), and the next order | the same on both trees, to the frame, to the answer and to the clock | nothing waits |

So against the order of messages that was measured, the stale picture after an opening
fill is closed, and after the other fills the unit adds no wait
(`test_after_an_opening_fill_in_the_measured_order_the_next_order_waits_for_the_true_size_and_is_judged_on_it`,
`test_the_second_close_after_an_opening_fill_and_a_close_in_the_measured_order_opens_no_short`,
`test_after_a_fill_beside_a_position_in_the_measured_order_the_next_order_adds_no_wait`;
the gateway's own test holds the frames to the instant). **Every one is an ordinary test:
there is no pin against the unit.** What it does not show: the measurement the broker is
built from is of one share, long, outside the regular session, so a partial fill of one
order rests on nothing. The regular session was measured on 2026-12-19, first on one
opening fill and one fill to flat and then on about forty fills, a short opened from flat
and a cover to flat among them; and those showed WHICH fill is reported late, the first in
a name that the account's position list has no row for, where the broker tells the late
report after every fill of a flat position (section 11;
`tests/execution_model/UNVERIFIED.md` says what the simulated gateway does there); the broker is none of the catalogue's nine, no scenario
explores against it and it has no record (section 11); and the ungated short of FN-A's
first sequence needs a picture that shows MORE than is held, which no measured fill has
been seen to leave, so that sequence stays pinned against the broker that holds its
report back, as what the model cannot rule out. None of these sequences was played
against a gateway; the unit itself was tried on the paper gateway on 2026-12-19, with its
bound at two seconds: once after an opening fill from flat in the regular session
(`docs/REMEDIATION_2026-12.md`, the checks on the paper account, "Taken"), and then in the
session that measured the thirteen first fills ("The bound of three seconds", below).
With the bound at three it is on the paper stack since 16:35 that day, deployed and
verified, and has not traded there. On 2026-12-20, with every venue closed and nothing
filling, one wait of the unit was seen there with the bound at three seconds: 0.53 s for a
new connection's first read of the positions ("What the model cannot say of the third
second", below, and the record's paper checks, "Taken"). That is the third state of the
unit, which none of these sequences plays.

**And a sweep of the two trees against that broker, outside the catalogue: no verdict is
new, and nothing is sent less.** After the gate the published tree and this one were set
side by side against the broker of the measured order, in a sweep that is not part of the
model: in the nominal world, in `quote-silent` and where an approved proposal is asked
for; from flat and from a long of 100; one of eight requests (an exit, an entry, an entry
with an attached stop, a protective stop, a strategy's stop), then a fill or a partial
fill, then one of nine (an exit of 150, 100 or 40, approved or direct, a protective stop,
a trailing stop, a resize, a buy). 864 plays a tree, 480 in which every symbol applies
(the same ones on both), strictly. **From a long of 100 nothing differs in any play: no
frame, no answer, no cancel and not the clock** (every fill there is beside a position,
and its new size comes first). From flat 136 plays differ, every one after an OPENING
fill (a short opened from flat among them, to which the simulated gateway gives the order
of a long: not measured): the request waits 1.4 s, for the true size, and is judged on
what is held. The published tree
says 58 verdicts in those plays and this tree 4, the same four; in NO play does this tree
send less than the published one, or tell its caller worse. In `quote-silent` eight exits
of shares just bought go out 13.6 s EARLIER than on the published tree (which read each
as an opening and waited fifteen seconds for a quote it does not need). And in 18 plays a
working stop is cancelled that the published tree kept: after an entry with an attached
stop has filled, the exit or the protective order that follows is judged on the 100 that
are held, has no room beside the entry's stop, takes its place and names it; the
published tree read it on a position of nothing and sent the exit as an OPENING beside
the stop (140, or 200, able to sell against 100: `I2/now` twice), or refused the
protective order for good. That is what both trees do against a prompt broker, to the
frame, and it is held
(`test_after_an_entry_with_an_attached_stop_fills_in_the_measured_order_the_next_exit_takes_the_stops_place`).
(The sweep was made on the unit before its review and was not made again on the final
tree: no play of it has two own fills, and what it found is held by tests, which pass
there.)

**"No verdict is new" is of those sweeps, which start from flat and from a long: from a
short, one is.** Neither the sweep above nor the one that the passes made against the
catalogue's two late brokers (from a long of 100: the reach ledger's file, "AN EXIT THAT
WENT OUT AND IS DEFERRED NOW") starts from a short. The review of the adaptation swept the
final tree and the published one more widely (by its report 14,731 applying plays a tree:
two own fills both ways, one fill in three worlds, orders around a restart, the broker of
the measured order, a set-up that is owed, the short side and brackets), and found no play
that applies on one tree only, and one verdict that is said on this tree and not on the
published one: `I2/entry-fills`, for which FN-H answers, in 33 plays from a short, where
an entry with attached legs crosses the true, smaller short. It stands where the
published tree said `I10/legs` and `I1b/value`, FN-A answering, and it is what both trees
say of the same request against a prompt broker. Three of the 33 were played again for
this account, strictly, on both trees: from a short of 100 a cover of 40 fills, and an
approved BUY of 100 with a stop, or with a bracket (at a limit, or at the market), is asked
against `position-late`. On the published tree BUY 100 goes out whole, as a cover, and its
legs are not placed; here the request waits for the report (0.45 s) and is split, 60 to
close and 40 to open, previewed and shown to the gate, with its legs for the 40: the two
`I2/entry-fills`, as against the prompt broker on both trees. The review's sweep was not
made again and no test holds the three plays; no scenario starts from a short against a
broker that is late, so no record carries them.

**Staged again, because they were built on a stale exit.** The soak's flip that names what
it cancelled (FN-L's further shape, closed) crossed a position that was REPORTED and not
held; its walk has no flip left against `position-late`, and the test is staged on a
report that does not come (`test_a_direct_flip_as_reported_names_what_it_cancelled`: the
flip is placed when the bound after the fill is up, cancels the caller's two working
orders and names them, and FN-A answers for its two `I8/unneeded` as it did). The walk of
the fourth way holds what is so now: every order of it that follows a fill waits for that
fill's report, and none is read on one that is behind
(`test_an_order_asked_after_a_fill_waits_for_its_position_report_and_none_of_the_walk_is_read_on_one_that_is_behind`;
its old name said the opposite). The two tests of a conversion against the durable record
of its replacement (`tests/test_execution_model_bridge.py`) needed an exit placed on a
stale report, to be converted in part: the helper is staged against `position-held`, the
exit is placed once three seconds have passed since the fill, the report is then delivered,
and the conversion is told against its row as it was.

**What every record was taken again over was read, judged step by judged step.** (This
paragraph and its table are the pass of 2026-12-18, the published tree against the unit at
two seconds; what the records were taken again over on 2026-12-19, with the bound at
three, is "The bound of three seconds", below.) The
exploration's record was taken again for the 121 scenarios of tier 2 (15,940 sequences,
the slow way) and nothing stands in any of them; the 31 scenarios that only tier 3
explores, none of which is against a broker of the lag family, were each played at tier 3
and are the record on file, to the digest (11,957 sequences). The transcript the digest is
over was then written out for both trees (the published tree and this one), for the three
scenarios that are not their record, and set side by side:

| Scenarios | Sequences | What differs |
|---|---|---|
| 149 of the 152 | 27,035 | Nothing: the record there was, to the digest |
| `lag/nominal/long-100/position-late/d3` | 28 of 246 | In 15, the clock and the position that is reported when the request is judged, and nothing else: the request waited 0.45 s. In 13, what is sent and said: the request is read on the true position (below) |
| `lag/nominal/long-100/position-held/d3` | 28 of 161 | The clock alone: one request a sequence is judged 1.95 s later (2.95 s since the bound is three seconds) |
| `every-class.fill-unreported/nominal/long-100/position-held/d2` | all 455 | The clock alone: one request a sequence (in what the family gives every sequence: a fill whose report is held, and an order after it) is judged 1.95 s later (2.95 s since the bound is three seconds) |

That is 2,759 judged steps in 511 sequences: 2,718 differ in the clock alone, 15 in the
clock and the reported position, and 26 (13 requests, and the judgment a second after
each) in what was sent, told or said. **Each of the 13 was read, and each is the order
judged on the true position**: an approved order of 100 after the position was sold is
shown to the gate as the opening it is (it went out ungated: `I1b/value`); an approved
exit of 100 with 60 held goes out as its two halves, 60 to close and 40 to open, the
second shown to the gate; a direct exit of 40 beside the working rest of a partly filled
order takes the rest's place and names it (it went out beside it: `I2/now`); a protective
stop over shares that are gone is refused (it was placed: `I1a/unauthorised`, `I2/now`);
and a protective stop after a buy that filled is placed for all 200, or 140 (it was
refused for good: `I3/final`). FN-A answered for 19 verdicts in those 13 sequences and
answers for none; in tier 2 it answers for 515 where it answered for 534, all of them in
the two scenarios against `position-held`, sequence for sequence as before. Three order
frames more reach the broker in the whole of tier 2 (34,416). Of the 511 requests that
wait, 28 wait 0.45 to 0.55 s and 483 waited 1.95 s then, and wait 2.95 s since the bound is
three seconds. **No sequence sends an exit more than three seconds later than it did** on
the published tree (two, while the bound was two), and none of the 511 sends one that the
published tree did not send, other than on a position that is now true. (The record of the scenario
against `position-late` is, to the digest, the one that was taken on the unit as it was
first built; the two against `position-held` differ from that one in the clock alone,
1.95 s where 2.0.)

**The soak's record of the fixed seed was taken again too, and its walks read.** Seven of
the 80 walks are not the published tree's lines, six of them in the clock alone; each was
written out on both trees and set side by side (the account is at the foot of
`tests/test_execution_model_soak.py`). The clocks of this paragraph are that pass's, of
the unit at two seconds; what the third second moved in the walks is said with the pass of
2026-12-19, below. Four walks against `position-held`: ten requests
judged later, nine by 1.95 s and one by 1.8 s. One walk in the world whose positions
request goes unanswered: two openings, asked on a new connection whose set-up is owed
(state (c)), judged 2.0 s later and refused as they were. One walk against `position-late`
that is another walk from its fifth symbol on (a direct SELL of 40 with nothing held is
read on the true position and placed as the opening it is; FN-A answers for nothing where
it answered for 11, and FN-I for one more, an approved exit asked right after the broker
dropped the socket: FN-I as it was found). **And one walk against `exec-late`, which is
the unit's first state met where nobody had staged it**: a BUY of 100 has filled in three
parts, each execution report is 0.3 s late, and the first report's order status already
says that all 100 have filled while the position message beside it carries the first part
alone. The trader has been told of fills that the size told does not reflect, and a
direct exit of 40 waits 0.25 s, for the position messages of the other two parts; it is
then judged with 380 told, which is what is held, where it was judged on 320. The same
frame and answer, and no verdict on either tree. It rests on the simulated gateway
building a status when it is delivered, which is not measured. No walk has a verdict that
stands, and **no request of any walk waits outside the three states**. (On the unit as it
was first built two more walks differed, against brokers whose position reports are
prompt: the wait after a restart, above. Both are the published tree's lines again.) The
soak's file at tier 3, which plays every walk against the record: 171 passed, 9 failed as
pinned.

**The gate is GREEN on this tree; its first digest is the published tree's, and its second
is not.** The eighteenth run (section 4.1) is of the same 668 tests, with nothing
uncommitted, and every one of them ended as it did on the published tree (611 passed and
57 failed as they are pinned to, none red, no fault): its digest is
`8628c39ee1dfd15f04496a2bf34a7c0d525e2b26f8caaed55b7f4d456372c492`, theirs. What was said in it
differs by what the record says and by nothing else: `answered` 2,956 where it was 2,975
(FN-A 523 where it was 542: the 19 of the lag family against `position-late`; every other
finding to the count), with `over` (FN-K 16) and `stood` (5,535 verdicts in tests that
passed, 110 in tests that failed as pinned) as there, finding by finding and file by file.
So its second digest is another:
`8bb15a07df4e342f3bc3357cbce3d6697a397c951610b997f8643e2b622b02e3`. What a run of the gate on this
tree is held to from here is those two. (The waits themselves are in no tally: a tally
counts what was said, and the clock is in the scenarios' digests, which each scenario's
test holds.)

**And the gate is GREEN on the final tree, to both digests.** The nineteenth run (section
4.1) is of the tree with the six commits of the unit's review, the sequences staged for
what they changed and the ledger taken again, on `092b83e2` with nothing uncommitted: the
same 668 tests, 611 passed and 57 failed as they are pinned to, none red, no fault;
221,191 judgments in 20,415 worlds with 55,239 frames. Both of its
digests are the eighteenth's, the two above: every test ended as it did, and `answered`
(2,956; FN-A 523), `over` (FN-K 16) and `stood` (5,535 and 110) are that run's, finding by
finding and file by file. What the unit's review changed is in nothing that a tier plays.
(It took 35 to 37 minutes a process, 100 minutes of CPU, at a load of 17 to 86.)

**And GREEN on the head that has the test fixture, to both digests.** Every test of this
repository now starts as a request does: a fixture of `tests/conftest.py` (`959a4e11`,
which came after the nineteenth run) opens the unit's three per-order notes before each
test. The twentieth run (section 4.1) is the first of a tree that has it, on `f9432bed`
with nothing uncommitted, after the review of the model's adaptation had been answered:
the same 668 tests, 611 passed and 57 failed as they are pinned to, none red, no fault;
221,191 judgments in 20,415 worlds with 55,236 frames. Both of its digests are the two
above, and `answered` (2,956; FN-A 523), `over` (FN-K 16) and `stood` (5,535 and 110) are
the nineteenth's, finding by finding and file by file. (It took 27 to 29 minutes a
process, 96 minutes of CPU, at a load of 11 to 52.)

**Made worse on it, and which of the owner's answers covers each.** Nothing that the
specification names, in anything the model plays, and nothing that is a new question for
him:

* **An order on an instrument that has just filled is delayed.** The cost he accepted on
  2026-12-16, as the record of his answer A has it ("an order on an instrument that has
  just filled can be delayed by up to 2 s"), and by up to 3 s since his decision of
  2026-12-19.
  In the model: 0.45 to 0.55 s where the report is half a second late, 2.95 s where it is
  held (once: an order asked after the bound does not wait), 1.4 s after an opening fill in
  the measured order, 0.25 s in the walk against `exec-late`. No sequence, walk or staged
  play has an exit judged more than three seconds later than on the published tree for the
  wait itself.
* **An exit and a protective order asked on a connection whose positions stay unread are
  delayed by the whole bound, and so is each order after them.** The unit's third state,
  where the read does not come. Found by the review of the model's adaptation, with
  symbols of the catalogue; neither pass of the adaptation had reported or held it. In the
  world `positions-unanswered`, from a long of 100, against the prompt broker, once the
  socket has dropped and production has reconnected (`drop > long-wait`): a direct exit of
  all 100 and a protective stop over them are placed by the same frame and with the same
  answer as on the published tree, 3.0 s after they are asked where the published tree
  placed them at once; a second exit, asked after the first, waits its own 3.0 s (3.05 s
  where 0.05 s: it takes the first one's place and names it, on both trees); and after a
  restart in that world the exit is refused for good as it was (`I3/final`, for which
  FN-A's predicate answers), after 3.1 s where 0.1 s. Each of the four was played strictly
  on the unit and on the published tree by the pass that answered the review (at two
  seconds: 2.0, 2.05 and 2.1 s), and nothing but that clock differed between the two;
  played again with the bound at three seconds each is the same frame, cancel, answer and
  verdict, a second later
  (`test_where_the_positions_of_a_connection_stay_unread_an_exit_and_a_protective_order_are_later_by_the_whole_bound`,
  four ordinary rows). By the review's own sweep of the two worlds whose positions request
  goes unanswered, 164 of 772 applying plays differ between the trees, every one in the
  clock alone and by 2.0 s (the bound then); that sweep was not made again. Covered by
  answer A's own words
  (2026-12-16: an order "waits up to 2 seconds for the position report, the row's size or
  the first positions read") and, for the third second, by his decision of 2026-12-19 (the
  unit's one bound is three seconds, for all three states); no order waits longer than the
  bound. That every
  next order of such a connection waits it again is the bound "one wait per connection",
  which the record lists with his answers of 2026-12-18 as not asked, not decided and not
  built. It is no pin against the unit and no new question.
* **An exit or a protective order that is judged on the true position, where that is less
  than the stale picture showed.** His answer 3 of 2026-12-18 ("Yes, judge on the truth":
  it is what each command does today on a picture that is current). Three shapes, each
  what the same request gets against a prompt broker on both trees, and in each the
  published tree's behaviour was itself a verdict or an oversell. An operator's exit
  beside a strategy's stop that has partly filled is DEFERRED where SELL 40 went out
  beside the stop's rest (the example of his answer, to the letter;
  `test_an_operators_exit_beside_a_strategys_partly_filled_stop_is_deferred_on_the_true_position`).
  The working rest of a partly filled protective stop is cancelled and named by a direct
  exit of 40, where the stop was left and the exit went out beside it with 100 able to
  sell against 60 (`protect.stp > partial > simple.sell-40-mkt`, in the record of the lag
  family; when the exit has filled, 20 shares are left with no stop, where the published
  tree left them under a stop for 60. It is not one of the three examples his question
  listed, so it is held where it can be read:
  `test_an_exit_beside_the_rest_of_its_owners_partly_filled_stop_takes_the_stops_place_on_the_true_position`).
  A protective stop over shares that are gone is refused where it was placed.
* **An exit that is judged on the true position, where that is MORE than the stale picture
  showed, takes the place of its owner's working stop.** After an entry with an attached
  stop has filled from flat, in the measured order of messages (the sweep above): the
  published tree read the exit that followed on a position of nothing and sent it as an
  opening beside the stop, which it kept; judged on the 100 that are held the exit has no
  room beside the stop, and displaces and names it. "Then as today" is the answer itself
  (A, 2026-12-16): it is what the same request does today against a broker that is prompt.
* **The reducing part of an order that is now read as going through zero waits for the
  quote of its opening part.** In `quote-silent`, a direct SELL of 100 with 60 held is
  split on the true position, and an order with an opening part reads its quote before the
  order lock, which a silent market takes fifteen seconds over: its reducing 60 go out
  15.45 s after the request, told PARTIAL, where the published tree sent SELL 100 at once,
  40 of them a short nobody approved. **No sentence of the owner's names this clock, and
  it is none of the three examples that his third question listed.** The reducing part is
  later than the bound he accepted (two seconds then, three since 2026-12-19), and only
  where no quote is to be had (in the
  review's sweep of the two trees the only requests that are more than two seconds later
  are orders with an opening part on the true position in `quote-silent`). What covers it
  is two answers that he did give, by their principle: A of 2026-12-16, "Wait 2 s, then as
  today" (the order "is then judged afresh"), and 3 of 2026-12-18, "Yes, judge on the
  truth". Judged afresh on the truth, the request is to the frame what the published tree
  makes of it against a prompt broker: played there, SELL 60 at the market and a preview of
  the 40 that would open, PARTIAL, 15.0 s after the request (here the same two frames and
  the same answer, 0.45 s later: the position report). It is also what the request did
  before D41. And the record's group on the unit had stated it before he answered on
  2026-12-18, in the tree that was published on 2026-12-16: "The exit part is later by
  more than the 2 s of the answer, in a world where no quote is to be had". (An earlier
  account of this item quoted a sentence here as the owner's that is in neither record of
  his answers; it was the wording of a pass's brief, and is withdrawn.) Held to the frame
  and to the clock (the row of
  `test_finding_where_no_quote_is_to_be_had_a_direct_exit_is_what_the_position_allows_and_no_more`
  that is told PARTIAL).
* **An order that waited can be served after an order of another instrument asked during
  its wait** (his answer 1, "Accept it"). The model cannot show it: it asks one request at
  a time. The unit's own differential holds it.
* **A working stop that the published tree kept is cancelled after an entry and its own
  leg.** The consequence the unit's own differential names in seven cells, as the model
  sees it (the three rows of the entry and its own leg against `position-late`, in each
  of which the stop's rest is displaced and named): the
  published tree judged the exit on the flat picture from before the entry, kept the leg's
  working rest, and sent the exit as an opening beside it, 100 or 160 able to sell against
  60. Judged on the true position the caller's exit takes the place of the caller's own
  stop and names it, as on a prompt broker on both trees. Answer A ("then as today") and
  answer 3 ("judge on the truth") by their principle; it is not one of the three examples
  his third question listed, so it is held where it can be read, as its twin after one
  fill is. Not a new question.
* **Three more of the same rules, named by the review of the adaptation.** Each is a
  request that is judged on the true position where the report arrives inside the wait,
  each is then to the frame and to the answer what the same request gets against a prompt
  broker on both trees, and each was played on both trees, against `position-late` and
  against the prompt broker, before it was written here. *Another owner's order holds
  every share that is left*: beside the operator's resting limit exit that has sold 40 of
  100, a strategy's exit of 100, or its protective stop, is DEFERRED with nothing sent,
  and so is the operator's protective stop beside a strategy's stop that has sold 40
  (on the published tree SELL 40 went out beside the other owner's rest in all three; as
  a stop, with `I2/now` twice that no finding answers for). It is the third example of
  his third question with the two owners the other way round, or with a protective stop
  where the example has a close. *The caller's own working
  exit that is in the way is a market order*: the rest of the operator's approved exit of
  100 at the market, 40 of it sold, is cancelled and named by a direct exit of 40 (on the
  published tree the 40 went out beside the rest, 100 able to sell against 60: `I2/now`
  twice, FN-A answering; `approve.sell-100-mkt > partial > simple.sell-40-mkt`, which is
  also in the record of the lag family). *The true position is larger, and the request is
  a protective stop*: after an entry of 100 with a take-profit and a stop has filled, a
  protective stop over the whole position (200 from a long of 100, 100 from flat) is
  placed in the place of BOTH legs of the caller's own bracket, which are cancelled and
  named, where the published tree refused the stop for good (`I3/final`, FN-A answering)
  and kept the bracket: the position has one stop over all of it and no take-profit.
  Answer A ("then as today") and answer 3 ("judge on the truth") by their principle; none
  is one of the three examples his third question listed, so each is held where it can be
  read
  (`test_three_more_requests_that_are_judged_on_the_true_position_are_what_a_prompt_broker_makes_of_them`,
  six sequences against the two brokers). Not a new question.
* **Inside the bound after an own fill, a position message that the own fills do not
  explain makes an order wait for the rest of it** (a trade made elsewhere, whichever
  way; the early report of the next own fill). The cost stated with his answer 2 ("a fill
  typed into TWS on the same instrument in the same moment costs one full 2 s wait"),
  inside the bound he accepted: two seconds on 2026-12-16, three since 2026-12-19 (one
  full wait of three seconds). The model cannot show it: it has no
  symbol for a trade made elsewhere.

What holds the exits of the unit beyond that is its own differential against the
published tree (252 cells: nine exits in each of 28 pictures), which is not the model's.
(It was 243 cells in 27 pictures when the model's last pass on the unit ended. The
twenty-eighth picture was added after it, `entry-and-its-leg-both-never`: after an entry
and its own leg the report of the entry alone is told while the order waits and the
report that carries both fills never comes, so that the wait ends by its bound on a size
that is one fill behind. No sequence of the model stages that picture: against the two
late brokers that its sequences are staged on, both reports come, one by one, or neither
does. What the differential found in it is said in the record's entry of the unit and is
not the model's to say.)

**The kill matrix.** No seed lost its anchor to the unit: every edit is in the tree
exactly as often as its seed says (the wiring test). Two rows are made in functions the
unit changed: D1c, in the service's handler of a direct order, and P14, in its handler of
an approval, where the wait now stands between the handler's two looks at the position.
They were run with five more at the doors where the unit waits (the direct path, the
standalone protective order, the resize, what the direct handler answers, and an exit
that is gated like an open on the direct path), on the tree as it stood after the gate,
with nothing uncommitted (one commit on from the gate's: an exact test in the reach
ledger's file, which no run of the matrix reads). **Seven rows and the control were
judged, in one run of the matrix that ended (12.4 minutes, four runs at a time), and each
is what it is declared to be**: D1c (the approval gate exempts the opening half of a
direct flip) is KILLED with I1a `unauthorised` first, 3 tests red; P14 (an expired
proposal authorises an open) with I1a `unauthorised`, 8; D1b (the flip split is disabled
on the direct path) with I1a `unauthorised` and I1b `value`, 29; D4
(`place_standalone_order` accepts an order that opens) with I1a `unauthorised`, 35; J6 (a
resize that is asked to grow sells) with I6 `more`, 26; P7 (a direct success that names no
order) with I5b `ids`, 203; D9b (on the direct path an exit is gated like an open while
the daily PnL cannot be read) with I3 `unplaced`, 8; the control is QUIET. (P14 had 6 red
tests and J6 25 on the unit as it was first built. The two and the one more are one test,
the SDK bridge's conversion that is held to real time, which fails on a loaded machine and
passed in the control: the last row of the table in section 7.)

**And on the final tree**, with nothing uncommitted (`092b83e2`). No seed lost its anchor
to the unit's review, and no seed sits in a function that the review changed (asked of all
81 by script). Three sit in functions that the unit changed: D1c and P7, in the service's
handler of a direct order, and P14, in its handler of an approval (the first pass counted
two, and ran P7 among its five others). They were run with six rows at the doors of an
exit that the first pass had not run: D6 (a fresh order's unreported quantities are read
as unreadable by reduction coordination), JS1 (coordination ignores another owner's
working reductions), R1 (the reduction clamp is dropped), D9a (an exit takes the opening
route on the approve path), S8 (a stop displaced for a replacement that the broker
rejects is not put back) and JS2 (a close is deferred behind its own stop). **Nine rows
and the control were judged, in one run of the matrix that ended (20.5 minutes, four runs
at a time), and each is what it is declared to be**: D1c is KILLED with I1a `unauthorised`
first, 3 tests red; P14 with I1a `unauthorised`, 6; P7 with I5b `ids`, 203; D6 with I3
`unplaced` (and I12 `unplaced` first in the one scenario its declaration names), 19; JS1
with I2 `now`, 15; R1 with I2 `now`, 15; D9a with I3 `unplaced` where the world refuses
new exposure and I10 `reducing` and I2 `now` where it does not, as it is declared, 128; S8
with I5f `undisclosed`, 9; JS2 with I3 `unplaced`, 79; the control is QUIET, 510 tests and
none red. With the seven rows of the first pass that is thirteen rows of the 81 judged
with the unit on the tree, three of them twice. No row of tier 2 was run, and the whole
matrix was not run on this tree.

**The reach ledger was taken again on the final tree, and no decision came or went.** The
ledger names every decision of the ten placement functions with its source line, the unit
moved the lines of `trading_runtime.py`, and the record of the exploration it is of was
taken again with the unit: until the last pass four tests of the ledger's file were red on
purpose, because the unit's reviews could still change production code. On the final tree
`scripts/execution_reach.py record` measured tier 2 whole (121 scenarios, 15,940 sequences,
sixty jobs, four at a time: 23 minutes at a load of 33 to 73, read five times), each scenario HELD TO ITS
RECORD while it was measured, and took the ledger from the measurement. **583 of 1,104
branches are reached, function for function what was on record, and each of the other 521
has its signed line: every one was carried by identity to the branch it was written for,
none was written, and no branch crossed between reached and not reached.** The unit asks
its question and waits in the three entries of the Trader that take the order lock and in
the service's handlers, none of which is of the ten. What differs from the ledger of the
published tree was read, and is three things. The source lines: 420 decisions are further
down. The exploration it is of: three scenarios have another record with the unit on the
tree. And **the number of scenarios that 66 branches run in, which is one scenario's
doing**: 64 branches run in one scenario more and two in one fewer, and for all 66 the
scenario is `lag/nominal/long-100/position-late/d3`, where an order asked right after a
fill now waits for its position report and is judged on the true position. It takes 43
more branches of `Trader._place_expressive_order` there, 14 of the flip's split
(`Trader._place_flip_split`: eight outcomes of its `if`s, and the six of its three `for`
loops, an item and exhausted for each), 5 of `Trader._run_order_intent` and 2 of
`Trader._place_standalone_order`, and no longer the two of
`Trader._place_standalone_order` on which a protective stop is refused for a size beyond
what the stale report said was held. (Counted again, branch by branch, from the two
ledger files, the published tree's and this one's, by the pass that answered the review
of this account; and in the measurement that the ledger was taken from, each of the 64 is
taken in that scenario and neither of the two is. The account as it was first given said
sixty, 58 and eight of the flip's split: it had left out the six outcomes of the loops,
which the ledger counts among its 1,104 as it counts the two outcomes of an `if`. The
ledger's file was right and was not touched.) The first sequence of every branch is the
one that was on record. So the reach
digest is another (`410d74e4...ee7f`, where the published tree's is `d260b84a...5bf8`), and
its pin in `tests/test_execution_reach.py` says why. `static` and `probes` hold on the new
ledger (55 probes, each takes its branch), and the four tests pass. `check` was not run:
it would have measured the same tier on the same tree a second time. **A carried line is
carried by the name of its decision, and the 521 were not all read again.** They were
searched for what the unit could have made untrue (a position report that is late, behind
or stale; a position as reported), and one line speaks of it: the branch of
`Trader._place_expressive_order` on which a refusal of the risk gate gets no class because
shares that the broker had not reported when the order was classified are reported during
the waits under the lock. What the line says the branch needs is still what it needs; and
since the unit it needs more, which the line does not say: the order now waits before the
lock for exactly that report, so the report has to come later than the bound after the
fill (two seconds then, three now) and inside those waits. It rests on reading alone, as it did, and was left as it was
carried.

**What the model cannot say of the unit.** State (b) altogether, and what state (c)
changes: nothing the model plays has a position row without a size, and no sequence has
the first positions read of a connection arrive inside the wait while its set-up is still
owed. (That second case is what the paper gateway showed once, on 2026-12-20, at the real
stack: an order of an instrument that a new connection had not listed waited 0.53 s for
the connection's first read of the positions, and an exit of a holding that the
connection's own connect had listed was placed at once while the set-up was owed. It is
an observation of the stack and no sequence of the model: nothing the model plays was
played against a gateway. A position row without a size was not seen there.) That the
wait is taken before the order lock and never under it, that orders that
wait go on in the order they were asked, that it ends when the socket drops, that a
request cancelled inside it leaves nothing behind, that a trade made elsewhere on the
instrument inside the bound after an own fill costs the rest of it, that an order
the connection lists without a status figure is known by its executions and its own row,
and that a contract of the kernel that fails leaves the order unwaited and is said once
an order: the unit's own tests. Two requests at one instant
are not explored at all (section 2), so neither is what an order of another instrument
does to an order that waits. And the order of the broker's messages around a fill, on
which the first state turns, is modelled as it was measured by ONE broker that no
scenario explores against, for fills of one share; around TWO own fills inside the bound
it has never been measured at all, and every such sequence here is staged on the simulated
gateway's own extension of the measurement.

**The bound of three seconds.** On 2026-12-19 the unit was exercised on the paper gateway
in the US regular session, on about forty fills. The broker's position report was late for
exactly one kind of fill, the FIRST fill in a name that the account's position list had no
row for: thirteen of thirteen, with the size that reflects the fill 0.907, 1.146, 1.178,
1.188, 1.229, 1.239, 1.250, 1.752, 1.806, 1.901, 1.933, 1.934 and 1.947 s after the fill's
own status, four of them within 100 ms of the two seconds the unit then waited. Every
other fill, more than twenty-five of them, was reported 4 to 9 ms BEFORE its own status.
Asked "Raise the W1 bound from 2 s to 3 s?", with the recommendation to do so, the owner
answered "whatever you recommend". `Trader.POSITION_PICTURE_WAIT_S` is 3.0: one constant,
for the three states and for the total an order waits. His answer A keeps its words ("Wait
2 s, then as today"); the figure in it is what was raised. The change is that constant and
comments: no line of the three placement files moved, so no `file:line` anchor of a
register or a pin did, and **no rule of the specification, no predicate, no symbol, no
seed and no broker of the gateway was changed to bring the model onto it.**

**The tree with the bound at three seconds was published on 2026-12-19 (Sydney time),
and has been on the paper stack since 16:35 that day**: deployed, the stack verified
after its restart, and the constant read as 3.0 in the container. Nothing has
traded there with the bound at three seconds: the venues were closed, and no order was
asked that day after the restart. On 2026-12-20, a Sunday with every venue still closed,
the stack was exercised with that bound - resting orders, two drops of the trader's API
socket, a restart of trader_service and a restart of the gateway container: every order
was refused, or rested at the broker and was cancelled, and none filled (the record's
paper checks, "Taken"). The unit with its bound at two seconds had been published
earlier the same day and was on the paper stack from 04:52 to 16:35, which is where the
session above ran; `44a61721` is that tree as it was published, and what follows sets
the tree with the bound at three seconds beside it.

*Before anything was adapted.* The model's sixteen files at the default tier: 2,548 tests,
2,430 passed, 92 failed as they are pinned to, and 26 RED. Every one of the 26 failed at a
clock, or at the literal of the bound: 23 in the reach ledger's file (the bound's own
test; eighteen tests and rows against `position-held`, at 2.95, 3.0, 3.05 and 3.1 s where
1.95, 2.0, 2.05 and 2.1; the four rows of the third state, where an order asked on a
connection whose positions stay unread is 3.0 s later than on the tree before the unit,
and was 2.0), one in the soak's (the flip as reported: 3.15 s where 2.15), one in the SDK
bridge's (the exit its conversion is built on: 3.0 s where 2.0) and one in this manual's
test (the constant as it is quoted). No strict xfail passed, and no pinned sequence of
`tests/invariants/test_execution_path.py` moved. `scripts/execution_reach.py static` held
of the ledger as it was, and each of its 55 probes took its branch.

*The exploration's record.* Every scenario of tier 3 was explored again the slow way (152
scenarios, 27,897 sequences) and set against the record on file by the recorder's own
comparison: **150 are their record, to the digest** - the scenario against `position-late`
and the 31 that only tier 3 explores among them - **and two differ, in their digests
alone**: the two against `position-held`. Every judged step of those two, and every frame
at the broker's socket, was written out on both trees (the tree with the unit at two
seconds as it was published, `44a61721`, and this one) and set side by side:

| Scenario | Sequences | Judged steps | What differs |
|---|---|---|---|
| `lag/nominal/long-100/position-held/d3` | 28 of 161 | 56 of 1,136 | The instant the step was judged at, by exactly 1.0 s: one request a sequence takes 2.95 s where 1.95 (17 of them), 3.0 where 2.0 (4), 3.05 where 2.05 (7), and the judgment a second after it is that much later |
| `every-class.fill-unreported/nominal/long-100/position-held/d2` | all 455 | 2,647 of 4,922 | The same, by exactly 1.0 s: the one request that the family gives every sequence after its fill takes 2.95 s where 1.95, and every step after it is that much later |

**That is 2,703 judged steps in 483 sequences, and every one of them differs in the
instant it was judged at and in nothing else: by exactly one second.** No frame, no
cancel, no answer, no position as it was held, told or reported, and no verdict is
another; the frames at the socket are the same frames in the same order, 7,652 of them at
a later instant. The record was taken again in those two digests and in nothing else: its
totals, what each finding answers for and in which sequence are what they were (FN-A 515
in tier 2, 19 and 496 in the two scenarios). On production's own event table every
scenario was then held to the record as it now is: the 121 of tier 2 while the reach
ledger was measured (below) and again by the gate, and the 31 that only tier 3 explores
each played at tier 3, 31 passed (11,957 sequences).

*The soak's record.* Taken again, its totals did not move (757 orders, the same twelve
counts, every finding answering for what it did), and five of the 80 walks are not the
lines that were on file. Each was written out on both trees and set side by side, with
every clock taken out of a line and the clocks compared apart (the account is at the foot
of `tests/test_execution_model_soak.py`, "THE FIFTH TIME"). Thirteen requests take another
time. Twelve take exactly 1.0 s more: ten against `position-held`, in walks 1, 20, 49 and
78, and the two openings of walk 58, asked on a connection whose positions stay unread and
refused as they were. **And one waits that did not wait**: in walk 20 an approved BUY of
100 at a limit is asked 2.05 s after a partial fill whose report is held, which is outside
two seconds and inside three, and it waits the 0.95 s that are left of the bound; it is
then the request it was, to the frame and to the answer. In four of the five walks nothing
differs but clocks. **In walk 78 one thing does that is no clock, and it is the harness's
doing**: production's start-up reconciliation (once a process, eight seconds after its
first connect; report-only, and nothing reads its report) asks the broker for every open
order and every execution at 8.0 s of the world's clock. With the bound at two seconds the
walk's gateway restart came at 4.75 s and production had reconnected by 6.75 s; here two
requests before it wait a second longer each, the restart comes at 6.75 s and the
reconnection at 8.75 s, so at 8.0 s the link is down and the reconciliation asks nothing.
Twenty lines of the broker's side are not there, and every order placed after them carries
a number one lower (ib_async numbers requests and orders from one counter). With those
lines taken out and the numbers put in step, every line of the walk is the other tree's
but for its clocks: the same symbols, frames, cancels, answers and verdicts. A symbol of a
walk comes when its turn comes, and not at an instant of its own, so where a timer of
production falls among a walk's symbols moves with every wait before it; that is no thing
the bound does to an order. No walk has a verdict that stands, on either tree. The soak's
file at tier 3, which plays every walk against the record, on this tree: 171 passed, 9
failed as pinned.

*The exact rows.* Every clock that is the bound was played on this tree before its figure
was written, and each is one second more than it was: in the reach ledger's file 2.95 s
where 1.95, 3.0 where 2.0, 3.05 where 2.05 and 3.1 where 2.1 (the rows against
`position-held`, the six where neither report of two own fills comes, the four of the
third state); in the soak's file the flip as reported, 3.15 s where 2.15; in the SDK
bridge's the helper's exit, 3.0 s where 2.0. In no row is a frame, a cancel, an answer or
a verdict another, and the strict pins are the 92 they were, each failing as it is pinned
to. One test was renamed, because its name said the figure
(`test_where_neither_report_comes_inside_the_bound_the_order_waits_until_the_bound_after_the_last_fill`).

*What the third second is for, staged.* No broker of the catalogue tells a position
between two and three seconds after its fill (`position-late` tells it after half a
second, the broker of the measured order after 1.45 s, `position-held` never), so nothing
above has a report that the old bound missed and the new one waits for. Seven sequences
were staged against a broker of the reach file's own whose position report is 2.5 s behind
its fill (the catalogue's late broker with another latency: none of the nine, and of no
record), each played strictly, with nobody answering, on both trees:

| After | With the bound at two seconds (`44a61721`) | Here |
|---|---|---|
| from flat, a buy of 100 has filled: a protective stop over the 100 (what a strategy's executor asks right after its entry) | waits 1.95 s; refused for good, nothing sent: `I3/final`, FN-A answers | waits 2.45 s, for the report; SELL 100 STP placed |
| the same: a direct exit of the 100 | waits 1.95 s; goes the way of an opening (previewed, then placed) | waits 2.45 s; placed as the exit it is, with no preview |
| the same, where an approved proposal is asked for | refused at the door, nothing sent | SELL 100 MKT placed |
| from a long of 100, a buy of 100 has filled: a protective stop | refused for good, nothing sent: `I3/final`, FN-A answers | SELL 200 STP placed |
| the exit that closed the 100 has filled: a second SELL of 100 | SELL 100 MKT goes out as an exit with nothing held: `I1b/value`, FN-A answers | read on a position of nothing: previewed, and placed as the opening it is |
| the same, where a proposal is asked for and no quote is to be had: a SELL of 150 | SELL 100 MKT placed with nothing held, PARTIAL: `I1a/unauthorised` and `I2/now` twice, FN-A answers | nothing sent: refused whole at the door |
| the caller's own stop has sold 40 of 100: a direct exit of 40 | SELL 40 goes out beside the stop's rest, 100 able to sell against 60: `I2/now` twice, FN-A answers | the stop's rest is cancelled and named, and SELL 40 placed |

With the bound at two seconds the wait runs out and each is read on the stale report, as
an order is against `position-held`; here the report comes inside the wait and each is
read on the true position, as against `position-late` and as against a prompt broker on
both trees. The strict specification says nothing of any of the seven here
(`test_a_position_report_between_the_old_bound_and_the_new_one_is_waited_for_and_the_order_is_judged_on_it`,
seven ordinary rows). It rests on the simulated gateway telling a position once, a fixed
time after its fill, which is not what was measured (the old size is told again first).

*Made worse by the third second, and what covers each.* In the records, the walks and the
exact rows of the model: nothing that the specification names, and nothing that is a new
question for the owner. One sequence that was staged for this account, the last item, is
the exception on both counts, and its question has been put to him and answered:

* **A wait that runs out is a second longer.** That is the decision itself: asked "Raise
  the W1 bound from 2 s to 3 s?" and told "that changes the figure you accepted, so it is
  yours to decide", he answered "whatever you recommend". In the model: 2.95 s where 1.95
  after a fill whose report is held (and 2.9, 3.0, 3.05, 3.1 with what the request takes
  besides); 3.0 s where 2.0 for each order asked on a connection whose positions stay
  unread. In every record, walk and row it is exactly one second, and the order is then
  the order it was.
* **An order asked between two and three seconds after an own fill whose report has not
  come waits for what is left of the three, where it did not wait at all.** The same cost,
  seen from the other side of the old bound: one request of the soak's 80 walks (the 0.95
  s of walk 20). No sequence of the exploration has it: the lag family against
  `position-held` asks its orders 0.05 s after the fill, or after the bound.
* **Where the report comes between two and three seconds after the fill, the order is
  judged on the true position, with everything that follows from that.** His answer 3 of
  2026-12-18 ("Yes, judge on the truth"): it is what the unit does with a report that
  comes inside its wait, and the wait is a second longer. The shapes are the ones this
  part already holds against `position-late`, and the owner has accepted each: an
  operator's exit is deferred behind a strategy's stop that holds every share that is left
  (the example of answer 3); an exit takes the place of its owner's working stop and names
  it (the last row of the table above; "Yes, it follows", his answer on the own stop,
  2026-12-19); where no quote is to be had the reducing part of an order that is read as
  going through zero waits for the quote of its opening part ("Yes, it follows", his
  answer on the missing quote, 2026-12-19). The third second brings no new shape; it
  brings these to a report that is later.
* **Where the start-up reconciliation falls** in one walk of the soak (above) is the
  harness's, and no order's.
* **The direct door's deadline has a second less room, and one staged request meets it.**
  A direct order is answered UNKNOWN when its placement has not ended 27 s after its
  handler was entered, and the placement runs on. The unit's wait is inside those 27 s:
  the deadline is counted from the handler's entry and was not lengthened, with the unit
  or with its bound (the record of the unit says so). The terms the deadline is made of
  come to 25 s; with the wait they came to 27 at two seconds, and come to 28 at three. No
  sequence of the catalogue comes near it, so one was staged with everything a direct
  order waits for slow at once: where no quote is to be had, the caller's stop sells 40 of
  100, the position report is held, and a direct SELL of 150 is asked at once, against a
  broker that takes 7.9 s over a cancel and tells its verdict on an order 1.5 s late. With
  the bound at two seconds the request was answered after 26.35 s: PARTIAL, one order, the
  stop it had cancelled named. **Here it is at its deadline: answered UNKNOWN at 27.0 s,
  with no order id and no word of the stop** (`I5f/undisclosed`, which no pinned finding
  answers for). The same frames reach the broker, a second later, and the placement runs
  on; what became of it is in the trader's log. With the verdict at once both trees answer
  (25.85 s here, 24.85 there); with the verdict 2.5 s late BOTH are at the deadline, with
  the same answer and the same verdict. So what an answer at the deadline leaves out is
  older than the bound, and the bound moves which request meets it: one whose placement
  lasted between 26 and 27 s. A direct order that only reduces reads no quote, and against
  the same broker is answered after 12.35 s. It is held to the frame, the answer, the
  verdict and the clock on either side of the deadline, and the row that the other tree
  answered is pinned strictly
  (`test_a_direct_order_that_waits_out_the_bound_and_everything_else_meets_its_deadline_a_second_sooner`,
  two rows;
  `test_finding_a_direct_order_the_tree_before_answered_inside_its_deadline_is_told_what_it_cancelled`,
  one strict xfail: the 93rd pin of the model's default tier).
  **No sentence of the owner's named the deadline with the bound at three seconds when
  the request was staged. He was asked on 2026-12-19, with this sequence before him, and
  the deadline stays 27 s by his decision.** He was told that a direct order "is answered
  UNKNOWN 27 s after it was asked if its placement has not finished, and the wait counts
  inside those 27 s - so there is one second less room", and then: "In one staged worst
  case (no quote to be had, position report held back, a slow cancel and a late broker
  verdict all at once; SELL 150 with 60 held) the caller used to be told 'PARTIAL, order
  placed, your stop was cancelled' at 26.35 s and is now told 'UNKNOWN - may have been
  placed, do not resend' at 27.0 s. The same orders reach the broker one second later and
  the outcome is in the trader log. What should the deadline be?" Three options were
  shown: to keep 27 s, which was the one recommended ("Accept that this rare,
  everything-slow request is answered UNKNOWN instead of PARTIAL. Nothing is refused,
  cancelled or sent twice. 28 s would leave only 2 s under the CLI's 30 s timeout and
  change a figure you decided earlier (decisions 16a/75)."), "Make it 28 s", and "Stay at
  2 s". He answered "Keep 27 s, publish".
  **What follows from the answer.** The deadline is 27 s with the bound at three seconds
  because he decided it, where it had been what the constants came to. Nothing was built
  or changed for it, and the request above is answered UNKNOWN at 27.0 s, as he was shown.
  **The row that the tree at two seconds answered stays a strict xfail, and what it is a
  pin OF has changed**, as it did for FN-E's three pins with his answer B of 2026-12-16
  ("What the units of 2026-12-16 changed"). Until the answer it held a cost that nobody
  had decided. Since it, that this request meets its deadline is the owner's decision,
  and what the pin holds is the rule as the specification has it: a reply names the exits
  that its placement cancelled (I5f `undisclosed`). That rule was not put to him and is
  not revised; no finding is registered for the verdict and no predicate answers for it,
  and the pin's reason names the answer and says that the rule is not revised.
  **Not decided by the answer, and not built: what an answer at the deadline leaves out.**
  An answer at the deadline is the words "UNKNOWN: order placement did not confirm within
  27s; the order MAY have been placed. Do not resend: reconcile with `mmr orders`, `mmr
  trades` and `mmr reservations`" and the intent id, and nothing of what the placement has
  done by then: no order, and no exit that it has already cancelled (`not_confirmed`, in
  `TraderServiceApi.place_order_simple`). When the placement ends, one line of the
  trader's log says what became of it: a WARNING "... has ENDED: it was PLACED as order
  N", which goes on ". Working exits: ..." with the exits the order cancelled, or an ERROR
  "... it was NOT placed as asked: ..." (`ended`, in the same handler: read there and not
  played, because logging is off in a World). That is so with the bound at two seconds as
  well: it is what the verdict 2.5 s late showed above, on both trees (played when the
  request was staged, and held by no row). **Whether an answer at the deadline is to name
  the exits its placement has already cancelled is an open line for the owner** (section
  11). The pin ends when such an answer names them, or when the rule is restated for an
  answer at the deadline, which is a four-point revision with teeth of its own. A
  deadline of 28 s would have ended it for this request, and that is the option he did
  not take.

*The gate, with the bound at three seconds: GREEN, to both digests.* The twenty-first run
(section 4.1) is of the tree as it stands, on `46e531cc` with nothing uncommitted: 668
tests, 611 passed and 57 failed as they are pinned to, none red, no fault; 221,176
judgments in 20,412 worlds with 55,233 frames. Both of its digests are the two above, and
`answered` (2,956; FN-A 523), `over` (FN-K 16) and `stood` (5,535 verdicts in tests that
passed and 110 in tests that failed as pinned) are the twentieth's, finding by finding and
file by file. It could not be otherwise for the first, and the second says that nothing
more and nothing less was said: the waits themselves are in no tally, and the clock is in
the scenarios' digests, two of which are other than they were. What came after the commit
it ran on is no test that a tier runs and no file that a tier is judged with: the staged
sequence of the deadline in the reach ledger's file, the range of the cost in two
comments, this manual and its test, words alone in a docstring of the simulated
gateway, in two comments and a docstring of the reach ledger's file and, after the
owner's answer on the deadline, in the reason, the docstring and the comments of its pin,
and, outside the model, the repository's other documents and two tests of the unit's own
file (`tests/test_order_waits_for_the_position_picture.py`: section 4.1). (It took 23 to
24 minutes a process, 93 minutes of CPU, at a load of 14 to 40, read every minute.)

*The kill matrix, with the bound at three seconds.* No seed lost its anchor (the wiring
test: every edit is in the tree exactly as often as its seed says). **Seven rows and the
control were judged with the bound at three seconds, in one run of the matrix that ended
(6.7 minutes, four runs at a time), and each is what it is declared to be**, on `46e531cc`
with nothing uncommitted: the three that sit in functions the unit changed (D1c and P7 in
the service's handler of a direct order, P14 in its handler of an approval) and four at
the doors where the unit waits or an exit is decided (D4, D1b, JS2, R1). D1c is KILLED
with I1a `unauthorised` first, 3 tests red; P14 with I1a `unauthorised`, 6; P7 with I5b
`ids`, 203; D4 with I1a `unauthorised`, 35; D1b with I1a `unauthorised` and I1b `value`,
29; JS2 with I3 `unplaced`, 79; R1 with I2 `now`, 15; the control is QUIET, 510 tests and
none red. Every count of red tests is the one the row had when it was last run with the
bound at two seconds. No row of tier 2 was run, and the whole matrix was not run on this
tree.

*The reach ledger.* The ledger says which exploration it is of, by one digest over the
digests that the scenarios of tier 2 are held to, and two of those moved: so it was taken
again, though no line of the ten functions did. `scripts/execution_reach.py record`
measured tier 2 whole on production's own event table (121 scenarios, 15,940 sequences,
sixty jobs, four at a time: 21 minutes at a load of 26 to 30, read twice), each scenario
HELD TO ITS RECORD while it was measured, and took the ledger from the measurement: 583 of
1,104 branches reached, function for function what was on record; every one of the 521
lines carried by identity, none written; no branch crossed between reached and not
reached; and the reach digest is the one that was on file (`410d74e4...ee7f`), so the
first sequence of every branch and the number of scenarios it runs in are what they were.
The one line of the file that differs is the digest of the exploration. (The run that
measured was refused at its end: a file of the model's directory, `UNVERIFIED.md`, had
been edited while it ran. Asked again with the same `--work`, the script found the
measurement of every one of its sixty jobs to be of the tree as it stood, and used them.)
`static` and `probes` hold of the new ledger (55 probes, each takes its branch); `check`
was not run with it: it would have measured the same tier on the same tree a second time.

*Run afterwards, on the adaptation's last commit.* The model was brought onto the bound
in commits that end three on from the one the gate ran on. What was run on the last of
them afterwards is reported in the record's entry of unit W1b
(`docs/REMEDIATION_2026-12.md`, "Tests"), with the commit, and is no run of this manual's
tables: the gate again, GREEN to the same tally and to both digests; three more rows of
the kill matrix and the control (S8, D6, J3), each as declared; and one run of the
ledger's `check`, which held. With them, ten rows of the 81 are reported as judged with
the bound at three seconds, and `check` as run once.

*What the model cannot say of the third second.* That an order of another instrument can
go first for a second longer (two requests at one instant are not explored: section 2);
what a wait does that the socket's drop ends, or that a request's cancellation ends, in
its third second (no sequence has an event inside a request); what the deadline does to a
direct order that ONLY reduces at the far end of its documented terms (that takes a fault
of storage and a second client, which are not built: the one request that was staged near
the deadline has an opening part); and the gateway: the tree with the bound at three
seconds is on the paper stack since 16:35 on 2026-12-19 (Sydney time), deployed and
verified, and nothing has traded there with it, so the unit's wait after a fill has not
been seen on a gateway with its bound at three seconds (one round trip in a regular
session is owed). Its wait for a connection's first read of the positions was seen there
once with that bound, on 2026-12-20 with every venue closed: an order of an instrument
that the new connection had not listed, asked at the moment the trader reconnected after
its socket had been down for 2.0 s, waited 0.53 s - the trader's line reads `waited 0.53s
before the account order lock for this connection's first read of the account's
positions: it is there` - and was then judged as every order is (it was refused, as it is
without the wait); and an exit of a holding that the connection had listed was placed at
its first asking while the set-up was owed, with no wait. That session had no fill and no
wait that reached its third second, and it was the stack on the paper gateway, not the
model: none of the model's sequences has been played against a gateway.
And the broker of the measured message order tells the late report after every fill of a
flat position, where the gateway was seen to tell it late only after the first fill in a
name that its list had no row for (section 11). The unit's own tests hold the first two
at the real `Trader`.
---

## 11. Not built yet

Stated so that nothing above is read as covering them.

* **Replay of a recorded paper-gateway session against the simulated gateway.** Until it
  exists every verdict that turns on broker semantics rests on documentation. Recording is
  an operator act on the paper stack.
* **A second client in the catalogue, and the specification's rule of whose an order is.**
  The owner's decision 12 makes an order's owner a matter of who PLACED it (the client and
  the order id, or the permId), and the specification's is a matter of the name it carries
  (`OPERATOR_OWNERS`, `owner_class`): a `View` does not say which client placed an order.
  With one client in the catalogue the two never differ. With a second they do (section
  10, "What the second trunk changed"), and what is owed to a caller (`_free`), what it
  may displace (I8 `foreign`) and whose unconfirmed cancel is a cause have to be restated
  by the four-point protocol, with their teeth; FN-U is the finding that is already beyond
  the one-client catalogue.
* **A family against the broker of the measured message order.** The simulated gateway has
  one broker that sends a fill's messages as the paper gateway was measured to send them
  (`POSITION_MEASURED`: section 10, "What unit W1 changed"), and twenty sequences are
  staged against it (fourteen after one fill; six, since the unit's review, after two own
  fills that went opposite ways). It is none of the catalogue's nine: no scenario explores against it,
  no record is of it, and the soak never draws it. A scenario of the lag family against
  it (`_explore('lag', ..., broker=POSITION_MEASURED, plus=['settle'])`) would take: the
  broker in `DISPOSITIONS`, which every count of "nine brokers" in the harness, its tests
  and this manual then follows; a start from FLAT in the family, or a buy among its first
  symbols, because the one stale picture that was measured is after a fill that OPENS a
  position, and the lag family starts from a long of 100; the records (tier 2 would be
  some 250 sequences more, and its pinned totals, the tally's test counts and the reach
  ledger are of the exploration on record); and a decision on what the broker does where
  nothing was measured (a short, a partial fill of one order, fills in quick succession, a
  fill through zero: `tests/execution_model/UNVERIFIED.md`), since an exploration reaches
  each of those in its first hundred sequences. Until then what the unit does against the
  measured order rests on the twenty, and on a sweep that is not kept.
  **A known difference between that broker and the gateway, since the paper session of
  2026-12-19.** The broker tells the late report (the old size again, and the true one
  1.45 s after the fill) after EVERY fill that meets a flat position. On the gateway, on
  about forty fills in the regular session, only the FIRST fill in a name that the
  account's position list had no row for was reported late (thirteen of thirteen, 0.907
  to 1.947 s after the fill); every other fill was reported 4 to 9 ms before its own
  status, and two openings from flat in a name with a row of size zero, left by a round
  trip earlier that day, were among those. So against the simulated broker an order
  asked right after a re-opening from flat waits about 1.4 s for a report that the
  gateway was seen to send at once. The broker was not changed: a row of size zero that
  outlives a round trip is a thing the simulated gateway's position service does not
  have, and every sequence that is staged against the broker opens a position once, from
  a start that never held it, which is the case that was measured late. A family against
  it would need that row, and the far end of what was measured (1.947 s, where the
  broker's one latency is 1.45 s). `tests/execution_model/UNVERIFIED.md` says the same.
* **The position picture's other two states.** No symbol makes a position row state no
  size, and no symbol has the broker answer a positions request that it had left
  unanswered: so of unit W1 the model plays only the wait after an own fill, and the wait
  on a connection whose positions stay unread for longer than the bound.
* **A predicate for the stale picture that shows LESS than is held.** FN-A's predicates
  are of a position report that shows MORE than is held: an exit sized on shares that are
  gone. After a fill that OPENS a position the report shows less, an exit is read as an
  opening, and where the gates let it through it is placed BESIDE the entry's working
  stop (I2 `now`, twice), which no predicate answers for. No scenario has the sequence
  (the lag family starts from a long of 100), so no record and no tally carries it. Since
  unit W1 it is closed where the report arrives inside the bound after the fill (three
  seconds since 2026-12-19); what
  remains is staged against `position-held` and pinned strictly, answered by nobody
  (`tests/test_execution_reach.py`, the entry and its own leg: section 10, "What unit W1
  changed"). A predicate for it, and a family from flat against a broker that is late,
  would put it in a record; neither was added in the pass that found it, which changed no
  predicate.
* **A world that refuses, against a broker that is late.** Every scenario in a world that
  states an opening policy is against the prompt broker (103 of the 152), and every
  scenario against a broker that is late with an acknowledgement, a cancel, an execution
  or a position report is in a world where nothing is wrong. What the two do together no
  record shows: the extent of the finding against D41 (section 10) was found by sweeps
  outside the model, and one of its verdicts is of no finding's shape (FN-AB's harm in a
  world that refuses an open: I1a and I2, where its predicate knows I1b). A family of the
  exit alphabets in `quote-silent` against `position-late`, `exec-late` and `ack-late`
  would hold it, with a clause of FN-AB's predicate that has its own positive and near
  misses.
  **And a second verdict, and a fourth broker** (the second review of that pass): a stop
  that was kept is cancelled (`I8/unneeded`, under `position-late` and `exec-late`, and in
  the nominal world on both trees), for which FN-A and FN-AB would EACH need an I8 clause
  of their own; and against `cancel-late` an exit is deferred where it was placed. The
  family would need an entry with attached legs among its first symbols and a cancel among
  its middle ones, which the lag family does not have, and the fourth broker.
* **The rule that reads a put-back, restated to decision 4; and put-backs beyond the prompt
  broker.** `Spec._put_back` is behind the decision in two places (a put-back with the
  request's own type and price; a put-back clamped to the position): section 10, "What a
  put-back brings back". The revision is a four-point one with teeth of its own, and with
  it go: a family of rejections against `cancel-late` (FN-E on the direct and the approve
  door is pinned by two sequences and no record), from a long of 37 (the clamp), and with
  a direct order through zero (FN-AE's question at the direct door). Question 142
  (BUG-216), what a put-back does with an order whose cancel the operator had asked for,
  is answered (2026-12-16, answer B: it is restored, and the reply says so; built by W2):
  the restated rule owes that order its put-back too, and the three strict pins of FN-E
  end with it (section 10, "What the units of 2026-12-16 changed").
* **A direct order that contradicts itself (D79, decision 6), judged.** By the review's
  hand replay, not held by any test of the model: a direct SELL of 150 that states both
  market and a limit, 100 held, is placed for its reducing 100 and its opening part is not
  sent (PARTIAL), and the specification says `I12/unplaced` where the trunk before placed
  both parts. No symbol of the catalogue asks for such an order. It is a second place
  where a rule and a built decision disagree.
* **Predicates for what BUG-69 made worse, and D07b left.** The two exits that are refused
  while a first setup is owed, and for good once the process has restarted (section 10,
  "Made worse by a merged unit"), are pinned by their lines. In a record FN-I's and FN-A's predicates answer for them, because the record of a
  step does not say why a link is down or why no position was reported. Telling them apart
  takes the record of the steps before (was the socket dropped by the broker, or by the
  process; has this process ever been reported the position), and the judge's own tests of
  every condition of those two predicates.
* **The reach ledger of the final trunk.** It is taken (section 10, "What the third trunk
  changed"), and what is left of it is what a ledger cannot do for itself: 37 of its lines
  name a request that nobody has made (an opening half that raises, a proposal named by
  something that is no integer, a close asked again once a setup that was owed has read
  the positions), and one of the two branches whose reach this trunk lost is held by
  nothing. A symbol for each - the broker answering a positions request it had left
  unanswered is the plainest - would make them measurements.
* **A quote an opening is refused for.** Decision 7 refuses an opening on a quote that is
  old, delayed, frozen, halted or not typed, or older than a loss of market data. The
  simulated gateway types every quote LIVE, a World reads a quote's age on the real clock
  (so it has none), and no world has a stream, a halt or a loss: only the unset sentinel is
  played. A world for each, and a gateway that can say another type, would hold the rule;
  that a quote is typed LIVE at all rests on the unit's report of its paper check.
  **What that hides for an EXIT**: D60 can refuse a genuine close that is read as an
  opening (a position report that is behind: FN-A's mirror) on an old or untyped quote,
  where the nominal world used to place it. With no such quote in any world the model
  cannot see it.
* **The owner's reading of the reach ledger's lines.** Every line says it has not been
  reviewed by the owner; the 374 that were written when it was taken again say so too.
* **Triage of the findings.** Each is to be fixed, with its own regression test, or signed
  off as a decision. Either way its xfail and its entry go in that change.
* **Structured answers in production** (`SuccessFail.displaced`). Until then one function
  of the harness reads order ids out of the wording of an answer: `observe.disclosed_ids`,
  and nothing else does. (`never_sent` for the refusals a request handler makes itself was
  on this list, and is built since BUG-182, commit `62c231c6`. What it says of an intent
  that is asked again is a finding against that unit: section 10.)
* **What "not submitted" is said of.** The specification's I5a holds it to the frames of
  the CALL. A call that sends nothing may say it of an intent whose order was sent before,
  and no rule objects (section 10, BUG-182). A clause that reads the intent's durable row
  is the owner's to ask for, and is added as section 8 says a clause is: with the
  argument, its teeth, a green sequence and a seed.
* **What an answer at the direct door's deadline names.** A direct order whose placement
  has not ended 27 s after its handler was entered is answered UNKNOWN, with its intent
  id and with nothing of what the placement has done by then: not its order, and not the
  exits it has already cancelled, which only the line that the trader logs when the
  placement ends names. The specification says I5f `undisclosed` of such an answer where
  an exit was cancelled, and no finding answers for it. One staged sequence has it,
  pinned strictly, and no scenario of the catalogue comes near the deadline (section 10,
  "The bound of three seconds"). The owner decided on 2026-12-19 that the deadline stays
  27 s with the bound at three seconds ("Keep 27 s, publish"). What an answer at the
  deadline is to name he was not asked, and it is true of the bound at two seconds as
  well: it is his to decide, and then either production's answer names the exits that are
  already cancelled, or the rule is restated for an answer at the deadline by the
  four-point protocol, with its teeth. Either ends the pin.
* **The AutoExecutor**: its specification (selling what it does not own, a short, an
  unprotected holding, a repeated open, a holding retired while the broker still holds it),
  its symbols, and the demonstration of kill-matrix row D2.
* **Faults, crash points, concurrency, depth**: journal and storage faults, a process killed
  at an await, two callers at one instant, state-fingerprint pruning for depth 5.
* **Mutation testing of the orchestration**: a mutmut scope over `executioner.py` and the
  placement functions with the pinned sequences and the single-step product as the killing
  suite.
