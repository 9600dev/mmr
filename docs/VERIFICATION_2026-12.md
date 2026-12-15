# Verification of the trade-execution path (December 2026)

Between 2026-12-10 and 2026-12-15 the code between a signal or an operator command and a broker order was assessed, covered by tests in work packages WP-01 to WP-29, and its defects registered and repaired in part. This is the summary for its maintainer; the repairs that are merged are recorded unit by unit in [`docs/REMEDIATION_2026-12.md`](REMEDIATION_2026-12.md), and what they changed for an operator is the section "Behaviours changed 2026-12-13 to 2026-12-16" of `CLAUDE.md`. Counts were taken on the trunk at commit `829fd8d9` (2026-12-15) unless a date says otherwise; "the start" is commit `a46ee8a`. The same counts as they stand at the final tree of the fix units, the tag `fast-batch-26` of 2026-12-16 (1,109 test files, 147 CrossHair targets in 51 modules, 70 modules in the mutation scope; 88,022 tests in the last whole run, which is of the tag `fast-batch-25`, five commits earlier), are in `CLAUDE.md` under "Testing" and "State of the gates"; the units merged between the trees are in the record, with the units of the fix plan that were never started under its "Not built".

## 1. The question, and the answer

The question: **if a decision on the order path were inverted or removed, would a test fail?** The contracted kernel (`order_math`, `exit_class`, `order_split`, `order_structure`, `protective_stop`) met that standard already. The code that turns a kernel answer into a broker order (`trading_runtime.py`, `executioner.py`, `trader_service_api.py`, `sdk.py`, `strategy_runtime.py`, most of `auto_executor.py`) did not: it carried no contract, was outside the mutation scope, and its examples almost never used a second instrument or account, an exchange rate other than 1, a multiplier, a short position or more than one working order.

The assessment graded 1,729 decisions: 1,284 on the order path in 16 subsystems, 445 in the eight areas around it that WP-20 to WP-29 cover. 25 were proven, 67 held by a property, 970 by examples that include the refusal branches, and 667 (38.6%) weakly or not at all. Each top gap was tested by writing the wrong implementation and running the tests that reach it: of 287, 227 were confirmed, 58 partly, 2 refuted.

| | At the start | On the trunk |
|---|---:|---:|
| Test files / tests collected | 405 / 9,741 | 875 / 74,151 |
| Files under `tests/invariants/` | 25 | 93 (12,805 tests) |
| `@given` properties | 124 | 979 |
| Files holding a Hypothesis state machine | 1 | 23 |
| Contracted functions checked by CrossHair | 39 | 116, in 43 modules |
| Modules in the mutation scope | 24 | 64 |
| Tests marked `xfail(strict=True)` | 0 | 794 |

The answer, in four grades:

- **Proven, within a budget.** The pure decisions, most of them extracted unchanged from the runtime code into modules of their own (`gate_evidence`, `reduction_capacity`, `resize_plan`, `gate_valuation`, `proposal_authorization` and others). Each carries `deal` contracts, is a CrossHair target and is mutated. A clean CrossHair result means no counterexample was found in the time allowed, not that none exists.
- **Tested.** What composes those decisions is exercised on the real `Trader`, executioner, journals and `ib_async`, with only the broker's socket replaced, by properties, state machines and tables.
- **Only pinned.** 794 tests are strict expected failures: each states the behaviour that is wanted and records that the trunk does not have it. A pin shows a defect is reproducible; it protects nothing.
- **Not covered.** Section 7.

## 2. The method

Six layers above the `ty` gate, which holds the kernel at zero diagnostics. `docs/VERIFICATION_TUTORIAL.md` teaches the first three from scratch.

- **Properties** (`tests/invariants/`, the owner's specification). They name a harm, not a mechanism. `test_reduction_capacity.py::test_no_book_of_working_orders_lets_an_exit_oversell_the_position` generates books of working orders with one-cancels-all groups and asserts, at the real placement chokepoint, that what an exit sends plus the most the book can still execute never exceeds the position.
- **Contracts and symbolic execution.** `gate_evidence.record_refusal` decides whether a gate record authorises an opening order. While that rule was inline in the chokepoint, dropping `unevaluable` from it passed 1,205 tests. It now carries five postconditions that share no expression with its body, and CrossHair searches for an input that breaks one.
- **Mutation.** With the capacity rule inline, "sum" replaced by "largest" passed 717 tests (130 shares working against 100 held). As `reduction_capacity.py` it scored 46 mutants killed, none surviving, when the package was accepted. Each package also had to kill a list of named wrong implementations: 1,079 of 1,080 were killed, and the one left is equivalent on today's code.
- **Differential tests.** A repair must leave every exit as it was. `tests/test_close_reduce_only_exit_differential.py` sends a table of exits through the CLI, the SDK, the RPC handlers and the `Trader`, and compares every order and cancel written to the socket with a column recorded on the tree before the repair; a cell that differs must be listed with the owner's sentence that accepts it. 66 test files added since the start are named for this (`*exits*`, `*_exit_differential`).
- **Model-based tests.** `tests/test_executor_lifecycle_machine.py` drives the real `AutoExecutor`, with its DuckDB state and SQLite journal, through event sequences Hypothesis chooses and checks after every step that it never oversells, never has two closes for one holding and never leaves a stop beside a close.
- **Real-stack harnesses.** `tests/ib3_harness.py` brings a real `ib_async` `IB` to API-ready on protobuf frames. `tests/reconnect_harness.py` runs the real `Trader` and `IBAIORx` against an in-memory gateway that can refuse, time out and drop. `tests/launch_mode_sandbox.py` executes the launcher scripts byte for byte in a scratch home.

## 3. The packages

Test counts are what the trunk collects in the files each package created (39,577 tests in 249 files). A further 24,078 tests in 221 new files came from the follow-up passes on the packages, from the repairs and from gateway recovery; 10,496 are in files that existed at the start.

| Package | Area | What it holds | Main test files | Tests |
|---|---|---|---|---:|
| WP-01 | Placement chokepoint | Which gate record authorises an opening; what working reductions reserve; the frozen order token | `test_chokepoint_sink_evidence`, `invariants/test_reduction_capacity` | 566 |
| WP-02 | Reduction coordination | Which working orders an exit competes with and may cancel; the cancel step | `test_coordination_cancel_step` | 646 |
| WP-03 | Money kernel | Resize plan, opening valuation, approver tier, exposure, `--amount` conversion | `test_money_kernel`, `test_tier_wiring` | 1,276 |
| WP-04 | RPC boundary | One door to the broker; the approved-proposal match; `set_risk_limits` | `test_rpc_surface_classification`, `test_proposal_match_wiring` | 3,234 |
| WP-05 | Gates, both paths | No opening share without authorisation; no exit refused | `invariants/test_gates_both_paths` | 691 |
| WP-06 | Order construction | Bracket legs, exit geometry, restoring displaced exits | `invariants/test_exit_geometry`, `test_leg_construction` | 1,456 |
| WP-07 | Broker truth | Tracker wiring, reconnect replay, execution snapshot, a fill recorded once | `test_execution_snapshot_scope` | 797 |
| WP-08 | IB boundary | Acceptance verdicts, routing, statuses on the real `ib_async` | `test_acceptance_real_wrapper`, `test_route_agreement` | 3,938 |
| WP-09 | Approve pipeline | What approve sends, sizing inputs, state under ambiguity | `test_approve_state_machine` | 706 |
| WP-10 | Operator commands | Side and size from CLI and SDK to the RPC; two listings of one ticker | `test_cli_buy_sell_dispatch`, `test_two_listing_book` | 1,909 |
| WP-11 | Executor decisions | Opening admission, emergency sizing, outcome of a failed submission | `test_executor_opening_admission` | 914 |
| WP-12 | Executor lifecycle | Holding scenarios, intent store, work queue | `test_executor_lifecycle_machine` | 229 |
| WP-13 | Strategy hand-off | Signal codec, opening authority, gauntlet at enable | `test_runtime_gauntlet_enable`, `test_signal_contracts` | 1,456 |
| WP-14 | Journals | Intent replay, reservation write failure, order-id floor | `test_reservation_write_failure` | 483 |
| WP-15 | Risk gate and filter | Gate decision, unreadable inputs, turnover cap | `test_gate_decision_kills` | 836 |
| WP-16 | Rebalancer | Price source, journal currency, what it may call | `test_rebalance_price_source` | 890 |
| WP-17 | Ledger | Fill pairing, proposal outcomes, report totals | `test_proposal_outcome_table` | 1,467 |
| WP-18 | Execution model | Every short sequence of requests through the real stack, judged at the broker's socket | not on the trunk (section 7) | - |
| WP-19 | Integration | Merging the packages; re-recording the gate baselines | baselines not re-recorded (section 7) | - |
| WP-20 | Identity | Which account and mode a process acts on; policy keys; the launcher | `test_identity_precedence`, `invariants/test_policy_keys` | 1,031 |
| WP-21 | Start-up, shutdown | Connect composition, shutdown order, supervision | `test_trader_shutdown_sequence` | 186 |
| WP-22 | Reconnect | The reconnect driver, re-subscription, feed recovery | `invariants/test_reconnect_driver_machine` | 345 |
| WP-23 | Price provenance | The snapshot path; a quote's completeness and age | `invariants/test_quote_completeness` | 562 |
| WP-24 | Bounded placement | Storage off the event loop, waits, RPC slots | `test_no_storage_on_event_loop` | 1,397 |
| WP-25 | Storage | Lock retry, the SQLite sidecar, backup, restore, compaction | `invariants/test_sidecar_two_connections` | 796 |
| WP-26 | Stale state | Services started on state older than, or foreign to, the broker | `invariants/test_stale_checkpoint_release` | 108 |
| WP-27 | Contract identity | The catalogue, the resolver, their writers | `test_catalogue_row_identity` | 750 |
| WP-28 | Non-stock instruments | Options, futures and pairs through SDK, CLI and gates | `test_cli_options_dispatch`, `invariants/test_gates_by_security_type` | 2,893 |
| WP-29 | Agent and host surface | Skill helpers, the loop engine, the role gate before the container proxy | `test_sdk_direct_order_unknown`, `test_agent_surface_isolation` | 10,015 |

## 4. The defect register

455 defects are numbered. The full registers and the owner's decision lists are kept by the owner outside the repository.

| Register | Defects | High | Medium | Low | Latent or unrated |
|---|---:|---:|---:|---:|---:|
| Order path, 16 subsystems (BUG-01 to 61) | 61 | 9 | 32 | 19 | 1 |
| Eight surrounding areas (BUG-62 to 112) | 51 | 4 | 27 | 17 | 3 |
| Pins that named no register entry (BUG-113 to 162) | 50 | 0 | 13 | 36 | 1 |
| Side notes of the work, read and challenged (BUG-163 to 455) | 293 | 4 | 71 | 218 | 0 |
| **Total** | **455** | **17** | **143** | **290** | **5** |

The last register by area: exits beside other working orders and protective orders 78; position reads, market data and the strategy service 49; restore, backup, the rebalancer, exchange rates and ledgers 32; journals, intents and reservations 31; the checks an opening must pass 24; proposals, approval and the agent surface 22; command-line output and which listing a command acts on 21; the repository's own safeguards 14; the gateway link 12; account, mode and configuration 10.

Status on the trunk, read from its history and its markers:

- **126** defects are named in the subject of a commit that changes production code. For **81** of them no expected failure names the defect any more. For **45** one still does, usually because the decided half is repaired and the rest waits for the owner (BUG-01, BUG-02, BUG-05), or because the repair was taken back when it refused or delayed an exit that goes out today (BUG-13, BUG-22). These counts and the five examples are of the tree `829fd8d9`; the counts were not taken again on the final tag, and every one of the examples has moved since (the units are those of the record). Decision 6 (BUG-01, BUG-02) is built for direct orders (D79). What waited of BUG-05 was decision 4, and it is built: nothing is cancelled before a refusal that can be known in advance (D35), and after IB rejects an operator's order the exits it cancelled are put back (D36 on `protect` and the operator's approve, D57 on a direct `close` or `sell`; the executor's close and the emergency close only report them, by the same decision); what those units left is among the record's open questions. The repair of BUG-13 is back, with the owner's answer Q14 (U29b). Of BUG-22 the subscription half is built (D75). On the tag, of the five only BUG-22 still has an expected failure of its own: the loader loads an entry whose conIds are not all integers, and the history backfill fetches the listing that answered a quoted conId (two strict markers in `tests/test_runtime_conid_identity.py`).
- **41** more are pinned by number and named by no repair commit.
- The 794 pins name 86 register numbers. 269 of them name a finding by its package label or a decision number instead; most of BUG-113 to 162 are pinned that way.
- Most of BUG-163 to 455 have neither a repair nor a pin of their own: 24 are named by a repair commit, 4 by a pin.
- A defect can also be closed by decision. BUG-04 (an exit sent in full after its position shrank) stands as accepted behaviour, and its twelve pins became a test of what is sent.

The owner took 77 decisions on 2026-12-13. A second list of about 150 questions is open; the ones that merged repairs left behind are listed, one line each, at the end of `docs/REMEDIATION_2026-12.md`.

## 5. Running the gates

```bash
uv run python -m pytest tests/ --timeout=60 -q --ignore=tests/test_ibrx_async.py   # the canonical gate
uv run python -m pytest tests/invariants/ -q --timeout=120                         # the specification alone
uv run python scripts/ty_gate.py                                                   # types: kernel at 0
uv run python -m pytest tests/test_verification_wiring.py tests/test_mutation_gate.py tests/test_kernel_purity.py -q
uv run python scripts/crosshair_check.py [module]                                  # 116 targets
scripts/run_mutation.sh all && scripts/run_mutation.sh check                       # never a bare mutmut run
uv run python scripts/coverage_gate.py run && uv run python scripts/coverage_gate.py check
```

Times, on a 16-core machine that was under heavy load throughout:

- **Suite.** The tests add up to three to four hours of pytest time (`tests/invariants/` alone: 45 minutes). The last serial run (2026-12-13: 39,344 passed, 1,402 expected failures) took 1 h 08 min. The serial command is the canonical gate; it has not yet been run at the present size, and every run of this work used `--timeout=600` or more. Up to the tree counted here, the last run in which every file passed was at `ae75ce07` (2026-12-15): 70,897 passed, 24 skipped, 830 expected failures, and one test that failed in its shard and passed alone (section 7). A later run at `e26c7fba` failed 37 tests in two files; they were repaired in the tests and re-run green at `54fec27c`. The run at `829fd8d9`, the tree counted here (2026-12-15, in shards, 42.5 minutes): 73,332 passed, 24 skipped, 794 expected failures, and ONE failure that failed alone as well - `tests/test_executor_emergency_sizing.py::test_a_contract_never_changes_what_a_call_does`, which lists every contracted function of three modules and had no case for `submission_outcome.claim_never_sent`, added by the last batch of merges. The next commit (`e6584f75`, that test file only) gives the table its case and the file passes there; the suite as a whole has not been run on it. Two whole runs on later trees of the same branch passed in every file (both 2026-12-15, in shards): at `ae500ef3` (899 files, 54 minutes) 74,593 passed, 24 skipped, 777 expected failures, and nothing failed; at `775ca930` (942 files, 38 minutes), 162 commits before the tag `fast-batch-12`, 76,239 passed, 24 skipped, 774 expected failures, and one test failed in its shard and passed alone (section 7). Each of the three whole runs after it on the way to the tag `fast-batch-12` (at `f161c31c`, `ab11b3a3` and `eb6ae0e8`) had a file that failed alone as well. The later tag `fast-batch-23` was run whole and nothing failed: 86,259 passed, 24 skipped, 579 expected failures (1,092 files in shards, 42.5 minutes); that run and the ones between the two tags are in `CLAUDE.md` under "Testing". The last whole run is of the tag `fast-batch-25` (2026-12-16, 1,103 files in shards, 28.1 minutes): 87,441 passed, 24 skipped, 557 expected failures, and nothing failed. The five commits between it and the final tag `fast-batch-26` were run with their neighbours and the static gates (4,304 passed, 19 expected failures), not with the whole suite; a whole run of that tag is not recorded here, and no serial run and no mutation pass was made on either.
- **Suite in shards**, for iteration: whole files only, eight processes. Balanced by file duration the runs took 28 to 36 minutes of wall time; the round-robin below is less even.

  ```bash
  git ls-files tests | grep -E '(^|/)test_[^/]*\.py$' | grep -v '^tests/test_ibrx_async.py$' | sort \
    | awk '{f = sprintf("/tmp/shard_%d.txt", NR % 8); print > f}'
  for i in 0 1 2 3 4 5 6 7; do
    .venv/bin/python -m pytest $(cat /tmp/shard_$i.txt) --timeout=900 -q -p no:cacheprovider > /tmp/shard_$i.log 2>&1 &
  done; wait; tail -n 1 /tmp/shard_*.log
  ```

  Re-run every file that had a failure alone, serially; that run is the verdict for the file.
- **ty and the wiring tests**: seconds.
- **CrossHair**: 87 targets took 67 minutes; one module's targets take minutes (two targets 217 s, five targets 10 minutes). Budgets are wall-clock: under load a clean result rests on less exploration.
- **Mutation**: 31 modules took six hours. mutmut resets earlier results at each run, so floors must come from one `all` invocation.

## 6. Rules for a change

1. **The specification is the owner's.** Add to `tests/invariants/`; never loosen or delete a property there to make code pass. A revision needs the four points of `tests/invariants/README.md`, and no commit touches both that directory and the implementation (`scripts/invariants_guard.py`).
2. **A pin is removed only by the fix.** Every expected failure is strict, so a repair makes its pin fail until the marker goes, in the same change. Do not delete a pin, reword it into passing, or turn it into a skip. A defect found is pinned before it is fixed.
3. **An exit is never refused.** A repair may refuse or report more for opening orders. It must not refuse, shrink or delay an order that reduces a position and goes out today; show that with a differential of exits. Repairs that could not meet this were taken back.
4. **A new pure decision** goes in its own module with `deal.pre` / `deal.ensure` under `deal.safe` (never `deal.has()` or `deal.pure`), a CrossHair target and a line in the mutation scope. `tests/test_verification_wiring.py` fails otherwise, and `tests/test_kernel_purity.py` reads its source for side effects.
5. **Fixtures are not unit**: a second instrument and account, a rate other than 1, a multiplier of 100, a short position, more than one working order.

## 7. Limits of this verification

- **The sequence-level model (WP-18) is not on the trunk.** It drives every sequence of its alphabet of requests and broker events, up to three deep, through the real stack against a simulated gateway. On the start commit 71 of the 81 rows of its kill matrix were caught, 4 are controls that must stay quiet, and one executor-level seed is not caught at all (the model has no AutoExecutor); it reached 395 of the 640 decisions of the ten placement functions. Its expectations are anchored to that commit and have to be re-taken on the final tree. Until then the trunk has no model of the placement path as a whole; each of its 23 state machines covers one component (the executor, the journals, the reconnect driver).
- **Mutation floors exist for 23 of the 64 modules in scope** (`scripts/mutation_baseline.json`), and `check` looks only at recorded modules. The scores quoted here were measured before the repairs. `auto_executor.py` and `order_lifecycle.py` were not re-measured.
- **No coverage floor is recorded.** `scripts/coverage_baseline.json` is absent, so `coverage_gate.py check` fails by design. Coverage was 74.2% of lines and 66.8% of branches of `trader/` at the start and has not been measured on the trunk.
- **Review depth is uneven.** Packages and early repairs had up to three review rounds and a full suite each. Repairs merged from 2026-12-14 to 16 had one review (two when the risk was high), the tests that reach the change, and one sharded suite per batch of merges. Seven places where two such repairs touched the same lines were merged by hand; each was read again on 2026-12-16 with scenarios through the real order path - two found sound, four with a gap of words or of a label that is repaired, and one real difference for a close that is not repaired and is the first of the owner's open questions (the record, "Places where two units were merged by hand").
- **The broker is simulated.** Tests run against the real `ib_async` and fakes below it. A few behaviours were measured on the paper gateway (the record lists them, and the measurements still owed, under "Checks on the paper account"); none on live.
- **WP-30 (further extractions) and WP-31 (the model extended to the surrounding areas) were not built**, and the contents table of `tests/invariants/README.md` lists 14 of the 93 files.
- **Unstable tests.** On the tree counted here `tests/test_loop_engine_exits.py::test_the_sessions_drawn_below_are_of_every_kind_in_numbers` failed after the files before it in a shard and passed alone (the run at `ae75ce07`). It is repaired on the tag `fast-batch-12` (`225a2219`): a Hypothesis sample called fixed drew about one value in twenty from the literals of every repository module the process had imported, and the test now empties that pool. Its sibling in the same file, `test_the_calls_drawn_below_return_and_raise_in_numbers`, took its sample the same way and is repaired the same way on the tag `fast-batch-23`. `tests/invariants/test_panel.py::TestExposureScalingOnlyEverReduces::test_an_underinvested_book_is_left_underinvested` fails about once in sixteen runs under load; the file is the same on the tag. A third test failed in its shard and passed alone in the run at `775ca930` (section 5): `tests/test_strategy_precompute_hook.py::TestPerfSanity::test_fast_path_not_slower_than_legacy` compared two wall-clock timings; on the tag it compares processor time, the best of five runs of each. One more test failed once, in a shard of the whole run of batch 24 (2026-12-16), and passed alone, in its file's serial re-run and on the next head: `tests/test_exits_asked_while_a_setup_is_owed_are_not_refused_for_good.py::TestTheRefusalOfAnExitIsNotKeptForGood::test_the_same_intent_asked_again_after_a_setup_has_completed_is_placed` (one parameter); its cause was not looked for.
