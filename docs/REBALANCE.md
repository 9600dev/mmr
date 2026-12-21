# Target-weights rebalancer (`trader/rebalance`)

The rebalancer bridges a low-frequency panel strategy to MMR's
`propose -> approve` pipeline. It reads a **targets file** (D08), works out
what one **sleeve** needs to buy and sell, and on `propose` creates **PENDING
proposals** through the ordinary pipeline. It never approves, places, cancels
or closes anything (D15): the operator approves each proposal by hand with
`mmr approve`, and the server-side gates apply unchanged.

```
uv run python -m trader.rebalance plan      <targets.json> | --sleeve <name> [--targets-dir DIR] [--band-pct 0.25] [--sells-only] [--json]
uv run python -m trader.rebalance plan      <targets.json> --offline [--bars-db DB] [--today YYYY-MM-DD]   # no trader_service: empty sleeve, stored closes
uv run python -m trader.rebalance propose   <targets.json> | --sleeve <name> [same flags; --offline is refused]
uv run python -m trader.rebalance reconcile --sleeve <name> [--dry-run] [--json]
uv run python -m trader.rebalance status    <sleeve> | --sleeve <name> [--targets-dir DIR | --targets-file F] [--json]
```

Exit codes: `0` success, `1` a refusal (nothing created) or a `propose` that
stopped midway, `2` a malformed targets file or usage error. Run it **inside
the container** (`./docker.sh -e`) with trader_service up: it reads the
proposal store, IB positions and IB execution receipts through `trader.sdk`.

Only `propose` (PENDING proposals) and `reconcile` without `--dry-run` (journal
rows) write anything; `plan`, `status` and `reconcile --dry-run` write nothing —
not even the journal table's schema.

`--sleeve <name>` takes the newest `<as_of>.json` under
`~/.local/share/mmr/data/targets/<name>/` (or `--targets-dir`); the
`<as_of>.benchmark.json` sidecar C02 writes beside it is ignored. A `.json` in that folder whose name is a date in another spelling (`20260915.json`, `2026-W38-2.json`) is refused by name (exit 2) by `plan` / `propose --sleeve` and by `status`: rename or move it. A file given by path is not subject to this. `plan` / `propose --sleeve <name>` refuse the file (`WRONG_SLEEVE`, exit 1, before any gateway is built) when its own `sleeve` field is not `<name>`; to plan a file for the sleeve it names, give its path. `plan
--offline` needs no trader_service at all: the sleeve is taken as EMPTY (no
positions, proposals or journal rows) and every ticker is priced at its stored
`pit_daily_bars` close on the file's `prices_as_of` (`--bars-db`, default the
`history_duckdb_path` of `LOWFREQ_RESEARCH_CONFIG`); NetLiquidation is reported
as unreadable, never guessed, and a name without a stored close is
`UNPRICEABLE`. It is the dry run for a historical targets file — the
staleness check runs as of the file's own `as_of` unless `--today` is given —
and can create nothing: `propose --offline` is refused (`OFFLINE`) before a
gateway exists.

## The workflow

1. **Generate targets.** A strategy (the sales-to-price sleeve from C02, or any
   other) writes `~/.local/share/mmr/data/targets/<sleeve>/<as_of>.json`:

   ```json
   {"schema": "mmr.targets.v1", "sleeve": "s2p", "as_of": "2026-09-28", "generated_at": "2026-09-28T21:05:00Z",
    "strategy": {"family": "equity", "id": "s2p_top_quintile", "module": "strategies.lowfreq_s2p",
                 "class": "S2PTopQuintile", "params": {"quantile": 0.2}, "source_sha256": "<sha256>"},
    "capital_usd": 10000.0, "prices_as_of": "2026-09-28", "weights": {"AAPL": 0.05, "MSFT": 0.05}, "notes": ""}
   ```

   Weights are long-only, each in (0, 1], summing to at most 1.0 **exactly as
   written** (parsed as decimals: `0.1 + 0.2 + 0.7` loads, `1.0000000001` does
   not); the remainder is cash.

2. **Plan (dry run).** `plan` prints the full order list — SELLs first, with
   price, notional, held and target shares — then expected cash after
   execution and post-execution gross exposure against capital. Read the
   `WARN:` lines (journal and IB disagree; an earlier batch still open), the
   `POSITION LIMIT would refuse` block and the `skipped:` block (no-trade band,
   or BUYs deferred by `--sells-only`).

3. **Propose.** `propose` recomputes the plan, checks for an open batch, and
   creates one PENDING proposal per order: explicit whole-share quantity, group
   `sleeve_<name>`, source `rebalance:<sleeve>:<as_of>`, reasoning naming the
   targets file and the strategy's `source_sha256`. If the store fails midway it
   stops, prints the ids it did create (real PENDING rows) and exits 1.

4. **Review.** `mmr proposals show <id>` shows the trusted fields and the
   rebalance metadata (target weight and shares, held-before, plan price);
   `mmr portfolio-risk` shows the batch's concentration effect.

5. **Approve by hand.** `mmr approve <id>` per proposal, SELLs first so the BUYs
   are funded; the normal gates run. `mmr reject <id> --reason ...` otherwise.
   The rebalancer never does either.

6. **Reconcile.** After the fills, `reconcile --sleeve <name>` journals every IB
   execution of the sleeve's EXECUTED proposals into `sleeve_fills` (D13), once
   each; `--dry-run` previews it. The submitted reduction of a FAILED proposal
   counts as well (see "How the sleeve is accounted"). Until it runs the sleeve reads as flat — and a
   flat sleeve is bought again. So live `plan` and `propose` first ask whether
   `reconcile` would add a row now, or can it still (`fills.check_journal_current`, read-only):

   * `UNRECONCILED_EXECUTIONS` — the broker shows executions the journal does
     not hold; the refusal lists each ticker's missing shares by side: bought
     (would be bought again) or sold (still counted as held). The check is by
     execution id against this sleeve's own rows: it refuses when, and only
     when, `reconcile` would add a row. Run `reconcile`.
   * `JOURNAL_UNCONFIRMED` — the execution evidence cannot settle it (the
     reason `reconcile` itself would refuse is quoted). Fix that first.
   * `ORDERS_WORKING` — the broker has not reported an order of one of the
     sleeve's EXECUTED proposals finished. EXECUTED means submitted: a MARKET
     DAY order approved after the close rests until the open, and a part-filled
     order is still working. The refusal lists each order (order id, proposal,
     broker status, filled / total; twelve at most, then `and N more`). Wait
     for the orders to finish or `mmr cancel <order_id>`, then `reconcile`.
     The journal is judged first: a part-filled, unjournaled, working order
     answers `UNRECONCILED_EXECUTIONS` until `reconcile` has run. The whole
     batch is withheld, whatever it would hold: `--sells-only` too, also when
     the only unfinished order is a BUY. A sale is not held back by this -
     `mmr sell` / `mmr close`, or `mmr propose <SYMBOL> SELL ... --group
     sleeve_<name>` and `mmr approve`, go out as typed. An order `mmr orders`
     does not list cannot be cancelled, and no command releases it yet.

   `status` prints the same condition as a warning above its table
   (`journal.current` in `--json`) rather than refusing. A sleeve with no
   EXECUTED order and no FAILED proposal with a submitted reduction is not checked against the broker, and `plan --offline` is
   unaffected. The scheduled `sleeve_upkeep` job runs `reconcile` every weekday
   evening (`docs/LOWFREQ_LIVE.md`); this check is what catches a day it did not.

   `propose` runs the check a second time after the open-batch check has passed
   and before it creates anything, so a proposal of the sleeve approved elsewhere
   while `propose` was sizing the plan is refused instead of proposed again; a
   broker read that fails at that second look is `JOURNAL_UNCONFIRMED`. `plan`
   looks once.

7. **Check.** `status <sleeve>` prints holdings, market value, open proposals
   and per-name drift against the latest targets file. A name whose price the
   planner would not size with (no quote, IB's unset number, NaN, zero or less)
   is shown with price and value `n/a` (`null` in `--json`), and the sleeve's
   market value and drift value then read `n/a`: `status` and `plan` use one
   check for what a price is. `plan`, `propose` and `status` print a WARN line
   naming the sleeve's EXECUTED proposals that carry no broker order id (the
   line `reconcile` gives): they cannot be matched to an execution, and if such
   an order filled its shares are not in the journal and a plan asks for them
   again. It is a warning; nothing is refused.

## How the sleeve is accounted (D13, D15)

The proposal store records submissions, not fills, so holdings come from the
**`sleeve_fills` journal** in the main DuckDB: one row per IB execution
(`sleeve, ticker, trade_date, quantity` signed, `price, commission, exec_id`
primary key, `order_id, proposal_id, recorded_at`). C02 reads it through
`SLEEVE_FILLS_DDL` / `SleeveFillsStore` and never writes it.

`reconcile` takes trader_service's read-only `execution_snapshot` for the
broker order ids of the sleeve's EXECUTED proposals, and of the reduction a FAILED proposal's `submission_outcome` records as SUBMITTED (`fills.submitted_reduction`; an unobserved reduction order is settled by receipts for the REDUCTION's quantity, not the proposal's): IB's **execution
receipts** (`execDetails`: one per execution, with IB's execution id, shares,
price and time) and the tracker's **order observations** (status, cumulative
fill). Each receipt becomes one journal row dated by IB's execution time. It is
deliberately not the event store's `ORDER_FILLED` rows, which are cumulative
deltas derived from `orderStatus` messages, stamped with observation time and
sometimes without an execution id.

Every EXECUTED order must be resolved affirmatively: an observation with a
known fill quantity that the receipts match exactly (zero filled, cancelled or
still working, counts), or receipts covering the whole submitted quantity.
Anything else refuses and journals nothing — an order the tracker never saw, an
`Unknown` fill quantity, receipts short of the broker's fill (`orderStatus`
before `execDetails`, or a fill outside IB's bounded history window) or
exceeding it, an unreadable snapshot, an incomplete replay or open-orders
refresh, or trader_service's own `complete: false` left unexplained. Treating
"no evidence" as "unfilled" would make the next plan buy the name again.
Orders still working at the broker are reported, and until they have finished
live `plan` and `propose` refuse (`ORDERS_WORKING`): reconcile again once they
finish.

**A FAILED proposal's submitted reduction is journaled too** (BUG-37, decision
44; unit D124 in `docs/REMEDIATION_2026-12.md`). An
approved order that crosses the account's position goes out as a reduction and
an opening remainder; when the remainder is refused the proposal ends FAILED
with the reduction placed. Read as "not EXECUTED", the shares it sold stayed
in the journal (25 journaled, SELL 25 approved with 15 held: 15 sold, journal
still 25). A FAILED proposal whose `submission_outcome` says a reduction was
`SUBMITTED`, with order ids and a quantity, is matched like an EXECUTED one for
those orders, against the reduction's quantity; `plan` / `propose` refuse while
it is unjournaled, working or unsettled, as for any order. A FAILED proposal
with order ids and no such block is ignored, and so is the block on any other
status: a crossing order whose opening half ended UNKNOWN leaves the proposal
APPROVED, and its reduction is not journaled by this rule.

Holdings are the journal's per-ticker sums, **counted in today's shares and
clamped to IB**: `min(journal, IB position)`, never more. The journal holds
executions as they were executed and IB's position is in today's shares, so
each row is multiplied by the recorded splits of its ticker (`corporate_splits`
in the history database, kept by `scripts/fetch_splits.py`) executed strictly
after its trade date and on or before the plan's date (BUG-19, decision 44;
unit D125 in the remediation record). 25 bought, a
2-for-1 split, IB 50: the sleeve holds 50 and buys nothing, where it counted 25
and bought 25 more. The count is exact (45 shares after a 7-for-5 split are
63), one `WARN:` line names each ticker a split changed (`AAPL: 25 journaled
shares count as 50 after the 2-for-1 split of 2026-09-15`), and the journal is
not rewritten. IB at a multiple of the journal with NO split recorded is still
outside shares. A split history that cannot be read, a recorded split that
cannot be applied and one executed within a session of the plan's date refuse
the plan (`SPLITS_UNREADABLE`, `SPLIT_UNAPPLIED`, `SPLIT_AT_HAND` below). A name a COMPLETE position read does not list is flat (and warned about); a
read trader_service does not report complete, or a stock position reported
without a finite size, is refused (`IB_UNREADABLE`);
IB positions the journal does not know are outside the sleeve, never touched.

Sizing is `floor(weight × capital / price)` through the contracted
`order_math.whole_shares_for_notional` kernel; a target worth less than one
share is zero. Prices come from the live snapshot (last, else bid/ask midpoint,
else close; a field that holds IB's unset value is not a price, and a name
with no price left refuses the plan as `UNPRICEABLE`). A name that left the targets is sold in full even inside the band;
other changes smaller than `--band-pct` of capital (default 0.25%) are skipped.
Turnover within a batch is not capped. There is no repair mode: every order is
exactly target minus held. If banded names holding more than target push
post-execution gross exposure above capital, the plan is **refused**
(`GROSS_EXPOSURE_EXCEEDS_CAPITAL`) and the message names the remedy — a smaller
`--band-pct`, or targets that leave cash. Expected cash after execution is
capital minus that exposure, never negative on an accepted plan.

**Position limit.** The live risk gate refuses an opening order whose resulting
position exceeds `risk_limits.max_position_size_pct` of NetLiquidation. `plan`
reads both, values each BUY's resulting position (outside shares included) and
marks the ones the gate would refuse; an unreadable NetLiquidation is reported,
never guessed.

## Refusals (non-zero exit, nothing created)

| code | when |
|---|---|
| `STALE_TARGETS` / `FUTURE_TARGETS` | `as_of` more than 5 NYSE sessions ago, or after today |
| targets refused (exit 2) | malformed file, weights summing above 1.0, non-long-only weights, bad sleeve name; a sleeve name, ticker or source hash that ends in a newline; with `--sleeve`, a `.json` in the sleeve's folder named with a date in another spelling |
| `WRONG_SLEEVE` | `plan` / `propose --sleeve <name>`: the newest `<as_of>.json` under `<name>`'s directory names another sleeve (nothing is read or created). `status <name>`: the latest file, or `--targets-file`, names another sleeve |
| `UNPRICEABLE` | any target or held name has no usable price (a price is a finite number above zero and below 1e300: ib_async's unset sentinel, 1.797e308, or a midpoint computed with it, is not one) |
| `IB_UNREADABLE` / `JOURNAL_UNREADABLE` | the IB book cannot be read, was not read completely (`positions_complete` of trader_service's execution snapshot is not true) or carries a stock position whose size is not a finite number; or the journal cannot be read. For `plan` / `propose` of a sleeve with EXECUTED proposals the journal check reads the book first, and the code shown is `JOURNAL_UNCONFIRMED` with `(IB_UNREADABLE: ...)` inside its message |
| `SPLITS_UNREADABLE` | `plan` / `propose` / `status` of a sleeve whose journal has rows: the split history cannot be read (`history_duckdb_path` not configured, no history database, no `corporate_splits` table, a failed query). A read that failed is not "no splits" |
| `SPLIT_UNAPPLIED` | a recorded split of a journaled ticker cannot be applied: no usable `split_to` / `split_from`, no execution date, or a ratio (or a fill's product of ratios) outside 1e-6 .. 1e6. Correct the record in `corporate_splits` and plan again |
| `SPLIT_AT_HAND` | a recorded split of a journaled ticker was or will be executed within one session of the plan's date (a calendar that cannot answer refuses too): nothing establishes when IB's position and quote change basis. Plan again from the second session after the split's date |
| `GROSS_EXPOSURE_EXCEEDS_CAPITAL` | post-execution gross exposure > `capital_usd` |
| `DUPLICATE_BATCH` | PENDING/APPROVED proposals already exist for this `sleeve/as_of` |
| `SLEEVE_BUSY` | PENDING/APPROVED proposals exist in the sleeve from an earlier batch |
| `NOTHING_TO_DO` | `propose` on a plan with no orders |
| `ORDERS_WORKING` | live `plan` / `propose`: an order of one of the sleeve's EXECUTED proposals (a manual proposal tagged into the sleeve's group included) has not been reported finished by the broker |
| `EXECUTIONS_UNREADABLE` | `reconcile`: no snapshot, receipts unreadable, replay or open-orders refresh incomplete, account unconfirmed |
| `EXECUTIONS_INCOMPLETE` | `reconcile`: no evidence or unknown fill quantity for an order, a fill quantity the broker row vouches for that is not a finite number, receipts not matching the broker's fill, unexplained `complete: false` |
| `EXECUTION_MISMATCH` | `reconcile`: a broker order contradicts its proposal's symbol or side |

## What it cannot do, by construction

The package reaches the world only through the ports in `ports.py`: read
proposals, IB positions, NetLiquidation, the execution snapshot and the recorded split history (`corporate_splits` in the history database, read-only); price a
ticker; create a proposal; write its own journal. `tests/test_rebalance_static.py`
walks the package AST and fails on any name or import of a trading action, the
proposal state machine, the event store or a raw RPC chain;
`tests/test_rebalance_propose.py` asserts the exact SDK calls and that no
trading method is ever invoked. Only `sdk_gateway.py` imports `trader.sdk`.

## How this is held

What stands behind the claims above, by name. The rebalancer only proposes; the orders its
proposals become take the ordinary approve path, whose verification is described in
[`VERIFICATION_2026-12.md`](VERIFICATION_2026-12.md) (the rebalancer is work package WP-16 there).

**The specification** (`tests/invariants/`, human-owned: a property is never loosened to make
code pass). Four files, fifteen properties, each naming a harm:

- `test_rebalance_sleeve.py` (P1 to P7) - a plan never sells more than the sleeve holds, never
  buys beyond its cash plus its own sale proceeds, every SELL reduces the account's live position,
  shares held outside the sleeve are never sold or counted, targets load with weights that sum to
  at most 1, `propose` creates exactly one PENDING proposal per planned order, and a journaled fill
  is a finite, side-signed quantity.
- `test_rebalance_unreadable_book.py` (P8 to P11) - a broker quantity that could not be read is
  never inventory and never a reason to trade; a position read that was not complete is not a flat
  sleeve; a recorded forward split is not outside shares.
- `test_rebalance_journal_current.py` (P12 to P14) - nothing is planned on a journal that is behind
  the broker, and `reconcile` writes every execution of the sleeve's orders exactly once or leaves
  the journal untouched.
- `test_rebalance_unfinished_orders.py` (P15) - nothing is planned while an order of the sleeve
  has not finished at the broker.

**Tests of sequences and of the adapter.** `tests/test_rebalance_machine.py` drives one sleeve
with its operator and its broker through the real command line (`plan`, `propose`, `reconcile`)
over sequences of states, where the other tests build one state by hand: the sleeve never asks
the broker for the same shares twice. `tests/test_rebalance_exact_journal_check.py` holds that
`plan` and `propose` refuse exactly when `reconcile` would add a row.
`tests/test_rebalance_splits.py` holds that a journaled fill is counted in today's shares,
exactly. `tests/test_rebalance_price_source.py` holds what the production adapter
(`sdk_gateway.py`) believes of a snapshot: the price a batch is sized at, and that IB's unset
sentinel is never one. `tests/test_rebalance_static.py` and `tests/test_rebalance_propose.py` are
the two named in the section above. In all, 28 test files are named `tests/test_rebalance_*.py`
(counted 2026-12-20 at `32b84941`).

**Types, contracts, mutation.** `trader/rebalance/` and `trader/lowfreq_live/` are in the type
gate's kernel scope, held at zero diagnostics. Six functions in three modules of the package
carry `deal` contracts and are CrossHair targets. Seven modules of `trader/rebalance/` and
`trader/lowfreq_live/targets.py` are in the mutation scope. Recorded floors
(`scripts/mutation_baseline.json`, last recorded 2026-11-15):

| module | killed | survived | floor |
|---|---:|---:|---:|
| `trader/rebalance/targets.py` | 400 | 19 | 0.954654 |
| `trader/rebalance/propose.py` | 159 | 9 | 0.946429 |
| `trader/rebalance/plan.py` | 444 | 34 | 0.928870 |
| `trader/rebalance/fills.py` | 516 | 60 | 0.895833 |
| `trader/lowfreq_live/targets.py` | 557 | 73 | 0.884127 |

**What that does not say.** The floors predate the December repairs of these modules (the split
rule, the exact journal check, the unreadable book, the working-orders refusal):
`splits.py`, `sdk_gateway.py` and `__main__.py` are in the scope with no floor, no mutation pass
has been made since the remediation, and a pass through the runner cannot complete on the
current tree until one test of the mutation oracle is put right. The survivors of the
2026-09-30 pass are listed one by one in [`MUTATION_REBALANCE.md`](MUTATION_REBALANCE.md), a
dated ledger whose figures are older than the floors above. Not covered by any of this: a split
the vendor has not recorded yet, and everything measured against a broker was measured on the
paper account.
