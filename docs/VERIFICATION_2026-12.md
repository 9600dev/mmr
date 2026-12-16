# Verification of the trade-execution path (December 2026)

Between 2026-12-10 and 2026-12-16 the code between a signal or an operator command and a broker order was assessed, covered by tests in work packages WP-01 to WP-29, and its defects registered and repaired in part. The merged repairs are in [`docs/REMEDIATION_2026-12.md`](REMEDIATION_2026-12.md) ("the record"), unit by unit; the execution model has its own manual, [`docs/EXECUTION_MODEL.md`](EXECUTION_MODEL.md). "The final tree" is the last tree of the fix units (the tag `fast-batch-26`) with the execution model merged into it; "the start" is the tree of 2026-12-09. Counts were taken on the final tree by command. The tags named in these documents (`fast-batch-1` to `fast-batch-26`) are names in the working repository in which the work was done and are not published. The published history of this repository was rewritten for privacy on 2026-12-15; the commit ids quoted here, in the record, in the other documents, in the tests and in the scripts were translated to it on 2026-12-16, so an id that resolves is a commit of the published history, and one that does not names a commit of a working branch that was not kept. The documents and result files under `research/` keep the ids they were written with, and `docs/RESEARCH_LOG.md` ends with the id each of those commits has in the published history.

## 1. The question, and the answer

The question: **if a decision on the order path were inverted or removed, would a test fail?** The contracted kernel (`order_math`, `exit_class`, `order_split`, `order_structure`, `protective_stop`) met that standard already. The code that turns a kernel answer into a broker order (`trading_runtime.py`, `executioner.py`, `trader_service_api.py`, `sdk.py`, `strategy_runtime.py`, most of `auto_executor.py`) did not: no contract, no mutation, and examples that almost never used a second instrument or account, an exchange rate other than 1, a multiplier, a short position or more than one working order.

The assessment graded 1,729 decisions, 1,284 on the order path and 445 in the eight areas around it: 25 proven, 67 held by a property, 970 by examples that include the refusal branches, 667 (38.6%) weakly or not at all. Of the 287 top gaps, each tried with a wrong implementation against the tests that reach it, 227 were confirmed, 58 partly, 2 refuted.

| | At the start | Final tree |
|---|---:|---:|
| Test files | 405 | 1,124 |
| Tests in a whole run | about 9,740 | 88,099, the fix units alone (section 5) |
| Test files under `tests/invariants/` | 25 | 98 |
| `@given` properties | 124 | 1,048 |
| Files holding a Hypothesis state machine | 1 | 23 |
| Contracted functions checked by CrossHair | 39 | 147, in 51 modules |
| Modules in the mutation scope | 24 | 70 (23 with a recorded floor) |
| Strict expected failures | 0 | 569, and the model's own |

The answer, in four grades:

- **Proven, within a budget.** The pure decisions, most of them extracted unchanged from the runtime code into modules of their own (`gate_evidence`, `reduction_capacity`, `resize_plan`, `gate_valuation`, `proposal_authorization` and others), each with `deal` contracts and a CrossHair target. A clean result means no counterexample was found in the time allowed, not that none exists.
- **Tested.** What composes those decisions runs on the real `Trader`, executioner, journals and `ib_async`, with only the broker's socket replaced: properties, state machines, tables, and the execution model's bounded exploration.
- **Only pinned.** Every expected failure is `xfail(strict=True)`: it states the behaviour that is wanted and records that the tree does not have it. A pin shows a defect is reproducible; it protects nothing. Pinned are the model's findings (section 2), the defects of section 4 that wait for a decision, and one result of the independent review of the seven places where two units had been merged by hand (two sound; four gaps of words or of a label, repaired): a physical close beside a position row that states no size is judged as an opening and refused on an unusable quote. `tests/test_close_beside_a_row_without_size_and_an_unusable_quote.py` holds it as found, with the close going out as a strict expected failure; it is with the owner.
- **Not covered.** Section 7.

## 2. The method

Six layers above the `ty` gate, which holds the kernel at zero diagnostics. `docs/VERIFICATION_TUTORIAL.md` teaches the first three from scratch.

- **Properties** (`tests/invariants/`, the owner's specification) name a harm, not a mechanism. `test_reduction_capacity.py::test_no_book_of_working_orders_lets_an_exit_oversell_the_position` generates books of working orders with one-cancels-all groups and asserts that what an exit sends plus the most the book can still execute never exceeds the position.
- **Contracts and symbolic execution.** `gate_evidence.record_refusal` decides whether a gate record authorises an opening. Inline in the chokepoint, the rule with `unevaluable` dropped passed 1,205 tests. It now carries postconditions that share no expression with its body, and CrossHair searches for an input that breaks one.
- **Mutation.** With the capacity rule inline, "sum" replaced by "largest" passed 717 tests (130 shares working against 100 held). As `reduction_capacity.py` it scored 46 mutants killed, none surviving. Each package also had to kill a list of named wrong implementations: 1,079 of 1,080 were, and the one left is equivalent on today's code.
- **Differential tests.** A repair must leave every exit as it was. `tests/test_close_reduce_only_exit_differential.py` sends a table of exits through the CLI, the SDK, the RPC handlers and the `Trader`, and compares every order and cancel written to the socket with a column recorded on the tree before the repair; a cell that differs must be listed with the owner's sentence that accepts it. 152 test files are of this kind (`*exits*`, `*_exit_differential`).
- **Model-based tests.** `tests/test_executor_lifecycle_machine.py` drives the real `AutoExecutor`, with its DuckDB state and SQLite journal, through event sequences Hypothesis chooses, and checks after every step that it never oversells, never has two closes for one holding and never leaves a stop beside a close. Each state machine covers one component.
- **Real-stack harnesses.** `tests/ib3_harness.py` brings a real `ib_async` `IB` to API-ready on protobuf frames; `tests/reconnect_harness.py` runs the real `Trader` against an in-memory gateway that can refuse, time out and drop; `tests/launch_mode_sandbox.py` executes the launcher scripts in a scratch home.

### The execution model

The order path as a whole. `tests/execution_model/` boots the real SDK, RPC handlers, `Trader`, executioner, risk gate, journals and `ib_async` against a simulated gateway and drives **every** sequence of a stated alphabet of caller actions and broker events to a stated depth (the gate, tier 2: 15,940 sequences in 121 scenarios, three steps deep where opening is allowed). Each step is judged at the broker's socket by `tests/invariants/execution_spec.py`, which imports nothing of the code it judges. Beside the exploration stand a single-step product of every catalogued action, a table of the placement chokepoint, a kill matrix of 81 rows (seeded defects and controls), and a reach ledger: which branches of the ten placement functions the exploration takes, with a signed line for each it does not (`scripts/execution_reach.py`; figures in the manual, sections 1 and 2).

**GREEN is the tally's word, not pytest's exit code.** `scripts/run_execution_model.sh` says GREEN only when the run is evidence (the tier collected whole, nothing skipped) and every test passed or failed exactly as it is pinned; a skip, an error or an unexpected pass is red. On the final tree tier 2 is GREEN by its own tally. The manual records three runs of it on the final tree's production code (section 4.1), with the same two digests in all three. The first was at the commit at which every record a tier runs had been taken again: 221,176 judged steps in 20,412 worlds, 55,230 order frames. The second was six commits on (what those commits change in a file a tier runs is file-and-line references in reason strings, and no test): 221,206 steps in 20,418 worlds, 55,242 frames. The third was made after row P6 of the kill matrix was declared again and one finding's predicate (FN-AE) was held to the approve path, the one change after the earlier runs in a file a tier is judged with: 221,176 steps in 20,412 worlds, 55,230 frames. Nothing committed after it is in a file a tier runs or is judged with. The step counts differ by a real-time test of the SDK bridge that retries under load; neither digest carries it. The specification and the judge were not changed to bring the model onto this tree, and its production code is byte-identical to the fix units' final tree. A green run still carries the pinned findings' verdicts: in each run 2,975 answered for by exact predicates and 5,535 standing in tests that passed.

**The kill matrix on the final tree.** Every one of its 81 rows has been run there, in three parts and never as one run (twelve rows and the control with the model's merge; the other 68 rows, and the control twice more, by the review of that pass). 79 of the 80 seeded rows and the control were as declared. Row P6 ("direct path: an order that cannot be valued passes the concentration check") was NOT KILLED, twice. Its declaration was out of date since D60: an opening in the world whose quote is IBKR's "no value" number is refused on its quote before the gate the seed corrupts is asked, so three of the eleven tests the row named stayed green. Where no quote arrives, and where it is -1, the row's rule named the seed first throughout: the seed had not escaped. The row is declared again on the final tree without that world and, run alone, is KILLED, with the control quiet. **The whole matrix was not run again after the row was declared again.** (On the tree of `fast-batch-17` the whole matrix was run at once: 80 of 81 rows as declared; the one that was not was re-made where its code had moved and is killed.)

**The reach ledger was taken again on the final tree.** The ten placement functions have 1,104 branches and tier 2 of the exploration reaches 583; each of the other 521 has a signed line that says what the branch needs or why it is out of scope. 153 lines were written for this tree from the code and three carried lines that were untrue of it were written again. An independent reader then read each of this tree's lines against the code and found three that said something false: two were rewritten at once, and the third was false in one sentence about which request takes its branch; none moves a figure given here. Reach was really lost in two branches of `Trader._place_expressive_order`, both because D60 refuses the "no value" quote one step earlier: the refusal of a bracket's legs judged against that quote, which is held again by a request made by hand, and an order valued on that quote, which is held by nothing. The figures come from one measurement of tier 2. The tests that hold the ledger to the source, like the rest of the model's own default-tier tests, run in the ordinary suite and pass on the final tree (their strict pins fail as pinned).

**Not run on the final tree**: tier 3 as a whole through the runner; a second measurement of tier 2 for the reach ledger; the whole kill matrix after row P6 was declared again; and, of the other gates, the mutation pass (section 7). The serial command was run once afterwards, on the tree published in the morning of 2026-12-16, and that run was not clean (section 5).

**What is pinned** (manual, section 10). Above all FN-A, FN-AB and FN-B: between a fill and the broker's position, execution or acknowledgement report that reflects it, the trader classifies and sizes the next order on the stale picture. A second close sent right after the first has filled goes out as an exit and opens a short; an exit beside its owner's unacknowledged resting exit is deferred. No unit in this tree covers it: the owner answered it for the position report (FN-A) on 2026-12-16 - not for a fill whose own execution report or status is behind (FN-AB), nor for an order the broker has not acknowledged (FN-B) - and the unit built from the answer is held (the record, the first group of "Open questions for the owner"). The fix units closed other findings (the manual lists them), and merged units are pinned for what they changed for an exit: one asked while a process's first set-up is owed is refused, and for good once the process has restarted (BUG-69; D07b repairs the repeat within one process); with market data dark a direct order is read before the broker has caught up, so an opening is placed, an exit cut or deferred and a stop that was kept cancelled (D41); an exit that has filled and is asked again is told that nothing was sent (C14); and since exits are put back after a rejection on the operator's `approve` (D36) and on a direct `close` / `sell` (D57), a stop whose cancellation the operator had asked for, and the broker had not yet confirmed, is put back by a close the broker rejects - placed again (it counts as put back when the broker accepts it or gives no verdict on it inside the acceptance wait), and until 2026-12-16 with no word in the reply that its cancel had been asked for (since unit W2 of that day the reply names the restored order as one whose cancellation had been asked for, with the command that cancels it again; what is put back is unchanged). `protect` did the same before (FN-E); these are two more doors. That last one was found by the review of the model's last pass: no sequence of the catalogue reaches it, each door is pinned in `tests/test_execution_reach.py` by a green exact test and a strict expected failure. The owner answered it on 2026-12-16: "Restore it and say so" (the record, "Answered 2026-12-16", answer B). **That the units made nothing worse that a rule names is true of the catalogue's sequences only.** Outside the catalogue that review's sweep found sequences with a broker rejection in which a verdict stands on the final tree and not on the tree of `fast-batch-17`: 450 of the 6,822 it played on both, and none the other way. By the review most of them are not the order path but the specification being behind the owner's decision 4, in two places: a put-back with the request's own side, type and price is read as serving the request, and a put-back cut down to the position is not taken for the order that was cancelled. A replay by hand in the same review shows it behind decision 6 as well (of a direct order that contradicts itself only the closing part is placed). The specification was not revised: that is the owner's (the record, "What the units made worse, and what became of each", and its open questions).

**What it cannot say** (manual, sections 2 and 11). It is bounded: three steps, two instruments, three quantities. Its broker is a model, so the paper smoke test stays necessary. One request at a time; a graceful restart only. Outside it: the AutoExecutor, the strategy service, the CLI, FX, options, futures, amount-sized orders, and a quote that is old, delayed, frozen or halted.

## 3. The packages

Tests are counted in the files each package created, as the last whole run of the fix units ran them: 37,880 in 248 files. A further 39,570 in 456 files came from the follow-up passes, the repairs and gateway recovery; 10,649 are in files that existed at the start.

| Package | Area | What it holds | Main test file | Tests |
|---|---|---|---|---:|
| WP-01 | Placement chokepoint | Gate evidence; what working reductions reserve | `test_chokepoint_sink_evidence` | 566 |
| WP-02 | Reduction coordination | What an exit competes with and may cancel | `test_coordination_cancel_step` | 646 |
| WP-03 | Money kernel | Resize plan, valuation, approver tier, `--amount` | `test_money_kernel` | 1,290 |
| WP-04 | RPC boundary | One door to the broker; the proposal match | `test_rpc_surface_classification` | 3,250 |
| WP-05 | Gates, both paths | No unauthorised opening; no exit refused | `invariants/test_gates_both_paths` | 691 |
| WP-06 | Order construction | Bracket legs, exit geometry, displaced exits | `invariants/test_exit_geometry` | 1,500 |
| WP-07 | Broker truth | Replay, execution snapshot, a fill once | `test_execution_snapshot_scope` | 797 |
| WP-08 | IB boundary | Acceptance, routing, statuses on real `ib_async` | `test_acceptance_real_wrapper` | 3,939 |
| WP-09 | Approve pipeline | What approve sends; state under ambiguity | `test_approve_state_machine` | 716 |
| WP-10 | Operator commands | Side and size from CLI to RPC; two listings | `test_cli_buy_sell_dispatch` | 1,935 |
| WP-11 | Executor decisions | Opening admission, emergency sizing | `test_executor_opening_admission` | 1,033 |
| WP-12 | Executor lifecycle | Holdings, intent store, work queue | `test_executor_lifecycle_machine` | 311 |
| WP-13 | Strategy hand-off | Signal codec, opening authority, gauntlet | `test_runtime_gauntlet_enable` | 1,458 |
| WP-14 | Journals | Intent replay, reservations, order-id floor | `test_reservation_write_failure` | 483 |
| WP-15 | Risk gate, filter | Gate decision, unreadable inputs, turnover cap | `test_gate_decision_kills` | 850 |
| WP-16 | Rebalancer | Price source, journal, what it may call | `test_rebalance_price_source` | 906 |
| WP-17 | Ledger | Fill pairing, proposal outcomes, totals | `test_proposal_outcome_table` | 1,467 |
| WP-18 | Execution model | Section 2 | `invariants/test_execution_path` | manual |
| WP-19 | Integration | The merge and the gate baselines | section 7 | - |
| WP-20 | Identity | Account and mode of a process; the launcher | `test_identity_precedence` | 1,204 |
| WP-21 | Start-up, shutdown | Connect, shutdown order, supervision | `test_trader_shutdown_sequence` | 203 |
| WP-22 | Reconnect | The driver, re-subscription, feed recovery | `test_reconnect_loop_retry` | 366 |
| WP-23 | Price provenance | A quote's completeness and age | `invariants/test_quote_completeness` | 563 |
| WP-24 | Bounded placement | Storage off the event loop, waits, RPC slots | `test_no_storage_on_event_loop` | 1,412 |
| WP-25 | Storage | Lock retry, the sidecar, backup, restore | `invariants/test_sidecar_two_connections` | 857 |
| WP-26 | Stale state | A start on state older than the broker's | `invariants/test_stale_checkpoint_release` | 133 |
| WP-27 | Contract identity | The catalogue, the resolver, their writers | `test_catalogue_row_identity` | 774 |
| WP-28 | Non-stock instruments | Options, futures, pairs through every door | `test_cli_options_dispatch` | 2,893 |
| WP-29 | Agent and host surface | Skill helpers; the role gate before the proxy | `test_sdk_direct_order_unknown` | 7,637 |

## 4. The defect register, and the remediation in numbers

455 defects are numbered. The full registers and the owner's decision lists are kept by the owner outside the repository.

| Register | Defects | High | Medium | Low | Latent or unrated |
|---|---:|---:|---:|---:|---:|
| Order path, 16 subsystems (BUG-01 to 61) | 61 | 9 | 32 | 19 | 1 |
| Eight surrounding areas (BUG-62 to 112) | 51 | 4 | 27 | 17 | 3 |
| Pins that named no register entry (BUG-113 to 162) | 50 | 0 | 13 | 36 | 1 |
| Side notes of the work, challenged (BUG-163 to 455) | 293 | 4 | 71 | 218 | 0 |
| **Total** | **455** | **17** | **143** | **290** | **5** |

The last register by area: exits beside other working and protective orders 78; position reads, market data, the strategy service 49; restore, backup, rebalancer, exchange rates, ledgers 32; journals, intents, reservations 31; the checks an opening must pass 24; proposals, approval, the agent surface 22; command-line output and listings 21; the repository's own safeguards 14; the gateway link 12; account, mode, configuration 10.

Status on the final tree, read from its history and its markers:

- **256** defects are named in the subject of a commit that changes production code. For **212** of them no expected failure names the defect any more; for **44** one still does, usually because the decided part is repaired and the rest waits for the owner.
- **19** more are pinned by number and named by no such commit. About **180** have neither a repair nor a pin of their own.
- Of the 569 strict expected failures, 334 name 63 register numbers; the other 235 name a finding by its package label, a decision or its own description.

The remediation, from the record: the owner took 77 decisions on 2026-12-13 and answered sixteen questions on 2026-12-15. **239 fix units** were merged in 25 batches (118 built from those decisions and answers, 81 repairs out of the triage passes, 34 of the first fix plan, 6 others), then five commits out of the review of the hand-made merges (four repairs, one tests-only). **Not built**: 28 planned units, the retire command of the answer Q12, and half of two more units, one of which (refusing an opening whose quantity is not a number) was merged and taken out again. **49 entries** of revised landed tests and spec files wait for the owner's signature, three of them revisions of a property. **Open questions for the owner**: some 220 one-line items. First the unit of answer A of 2026-12-16 (W1), built and held for the owner's sentence (three questions). Then what the execution model found: the stale picture after a fill (FN-A, FN-AB, FN-B; answered for the position report on 2026-12-16, the unit held); what two merged units left of an exit, refused for good after a restart when it was first asked while a set-up was owed, and told "nothing was sent" after it filled; a stop put back by a rejected close after its cancel had been asked for (answered 2026-12-16: it is restored and the reply says so, unit W2 of the record), and a waiting bracket leg that comes back as a live order against the shares already held; and the three places where the specification is behind a built decision. Then the close refused beside a position row with no size: two repairs were measured, and each lets through openings that are refused today (answered 2026-12-16 with neither repair: the order waits up to 2 s for the row to state its size - answer A, the unit held, so the line stays open).

On 2026-12-16 the owner answered six questions (the record, "Answered 2026-12-16"), and three units built from the answers have their entries in the record: a put-back that restores a stop whose cancellation had been asked for says so in the reply and in the trader's log (W2); a self-check on a path an exit can pass is asked guarded and counted, so that its failure is reported and does not stop the order - five functions are asked that way, and the contracts that were on shared paths before are not converted (W3); and the pulse's `unsettled_reservations` counts the reservations that hold exit capacity (W4). The answer on the stale position picture ("Wait 2 s, then as today") was built as unit W1 and independently confirmed the same day, and is held outside the published tree until the owner has said his sentence on one consequence of it (the record, the first group of "Open questions for the owner"): an exit that waited can be served after an order of another instrument asked during its wait, later than the 2 s the answer accepts. A defect found after the confirmation (after a restart an order can wait its 2 s outside the three states the answer names) has to be repaired as well before it is merged. Nothing in this tree waits for the position picture, and the stale picture after a fill and the close refused once in the first moments of a connection are as this summary describes them.

## 5. Running the gates

```bash
uv run python -m pytest tests/ --timeout=60 -q --ignore=tests/test_ibrx_async.py   # the canonical gate
uv run python -m pytest tests/invariants/ -q --timeout=120                         # the specification alone
uv run python scripts/ty_gate.py                                                   # types
uv run python -m pytest tests/test_verification_wiring.py tests/test_mutation_gate.py tests/test_kernel_purity.py -q
uv run python scripts/crosshair_check.py [module]                                  # 149 targets since unit W3 (147 on the final tree)
scripts/run_mutation.sh all && scripts/run_mutation.sh check                       # never a bare mutmut run
scripts/run_execution_model.sh                                                     # the model's tier 2, with its tally
scripts/run_execution_model.sh kill                                                # its kill matrix
uv run python scripts/coverage_gate.py run && uv run python scripts/coverage_gate.py check
```

- **The suite** is about 87,500 passing tests without the model's, whose default-tier tests run in it. The serial command is the canonical gate. **It was not run at this size in the remediation**, where every whole run was made in shards. **It was run once afterwards, on 2026-12-16, on the tree published that morning, and was not clean**: one process, `--timeout=900`, 5 h 13 min on a machine that was running other suites: 89,738 passed, 1 skipped, 656 expected failures and 4 failures - one test of `tests/test_exits_asked_while_a_setup_is_owed_are_not_refused_for_good.py` and three rows of one test of `tests/test_own_sell_at_the_broker.py`. Run alone afterwards on the same tree, the two files passed (240 passed); why they failed in the serial run was not looked for. The last whole runs: the tag `fast-batch-25`, 87,441 passed, 24 skipped, 557 expected failures, no failure (eight shards, 28 minutes); the final tree of the fix units, 87,506 passed, 24 skipped, 569 expected failures, no failure (2026-12-16, six shards, 51.7 minutes on a loaded machine). The whole run of the final tree with the model, in the form in which it is published: 89,741 passed, 2 skipped, 656 expected failures, no failure (2026-12-16, eight shards, 32.7 minutes). The whole run of the tree published in the evening of 2026-12-16 (that tree with the commit ids translated, the units W2, W3 and W4, and the execution model adapted to them; unit W1 is not on it): 90,061 passed, 2 skipped, 656 expected failures, no failure (2026-12-16, eight shards, 53.4 minutes).
- **In shards**: whole files only; about 30 minutes in eight processes on a 16-core machine that is otherwise idle.

  ```bash
  git ls-files tests | grep -E '(^|/)test_[^/]*\.py$' | grep -v '^tests/test_ibrx_async.py$' | sort \
    | awk '{f = sprintf("/tmp/shard_%d.txt", NR % 8); print > f}'
  for i in 0 1 2 3 4 5 6 7; do
    .venv/bin/python -m pytest $(cat /tmp/shard_$i.txt) --timeout=900 -q -p no:cacheprovider > /tmp/shard_$i.log 2>&1 &
  done; wait; tail -n 1 /tmp/shard_*.log
  ```

  Re-run every file that had a failure alone, serially; that run is the verdict for the file.
- **ty and the wiring tests**: seconds. On the fix units' final tree: kernel 0 diagnostics, advisory 84, none beyond the baseline.
- **CrossHair**: 147 targets, none with a counterexample, 113 minutes (run on the tag `fast-batch-25`; the five later commits touch no target). Budgets are wall-clock: under load a clean result rests on less exploration.
- **Mutation**: 31 modules took six hours when last run. mutmut resets earlier results at each run, so floors must come from one `all` invocation.
- **The model**: in its first two runs on the final tree tier 2 took 104 to 108 minutes of CPU, 30 to 37 minutes in four processes (95 to 119 and 20 to 75 over all its whole runs, by the load); the whole kill matrix took 91 to 163 minutes in the three whole runs the manual records, four runs at a time, by the load (none of the three was on the final tree, where its rows were run in parts). The manual's section 4 has every command, the reach ledger's included.

## 6. Rules for a change

1. **The specification is the owner's.** Add to `tests/invariants/`; never loosen or delete a property there to make code pass. A revision needs the four points of `tests/invariants/README.md`, and no commit touches both that directory and the implementation (`scripts/invariants_guard.py`). `execution_spec.py` is part of it; there every removed line of code is a revision.
2. **A pin is removed only by the fix.** Every expected failure is strict, so a repair makes its pin fail until the marker goes, in the same change. Never delete a pin, reword it into passing, or make it a skip. A defect found is pinned before it is fixed.
3. **An exit is never refused.** A repair may refuse or report more for openings. It must not refuse, shrink or delay an order that reduces a position and goes out today; show that with a differential of exits. Where a merged repair did, it was taken back or is pinned against itself.
4. **A new pure decision** goes in its own module with `deal.pre` / `deal.ensure` under `deal.safe` (never `deal.has()` or `deal.pure`), a CrossHair target and a line in the mutation scope; `tests/test_verification_wiring.py` fails otherwise.
5. **Fixtures are not unit**: a second instrument and account, a rate other than 1, a multiplier, a short position, several working orders.
6. **A change to the order path** runs the model's tier 2 before it is pushed; a change to the model or its specification runs the kill matrix.

## 7. Limits of this verification

- **The mutation pass was not re-run after the remediation.** `scripts/mutation_baseline.json` holds floors for 23 of the 71 modules in scope (70 on the final tree; unit W3 added `order_reference.py`, with no pass and no floor), the ones it listed before; `check` looks only at recorded modules, and most contracted modules the remediation added have none. The scores quoted here predate the repairs. To run it: `scripts/run_mutation.sh all`, then `check`; `baseline` records floors (a reviewed act).
- **The one serial run of the whole suite was not clean** (2026-12-16, on the tree published that morning: 4 failures in two files, which pass when run alone; section 5). No serial run was made of the tree published in the evening.
- **No coverage floor is recorded.** `scripts/coverage_baseline.json` is absent, so `coverage_gate.py check` fails by design. Coverage was 74% of lines and 67% of branches of `trader/` at the start and has not been measured since.
- **The model** has the limits of section 2. Not run on the final tree: tier 3 as a whole through the runner; a second measurement of tier 2 for the reach ledger, whose figures and whose check rest on one; and the whole kill matrix after row P6 was declared again (every row was run there in parts, and that row alone since). One of the two branches whose reach the final tree lost is held by nothing, and where the specification is behind a built decision (section 2) no sequence of the catalogue reaches it.
- **Review depth is uneven.** Packages and early repairs had up to three review rounds and a whole suite each; later repairs one review (two when the risk was high), the tests that reach the change, and one sharded suite per batch.
- **The broker is simulated.** Tests run against the real `ib_async` and fakes below it. Some behaviours were measured on the paper account (the record, "Checks on the paper account", lists those taken and those still owed); nothing was measured on a live account.
- **Not built:** further extractions (WP-30), the model extended to the surrounding areas (WP-31). The contents table of `tests/invariants/README.md` describes 16 of the 98 test files.
- **Unstable under load.** `tests/invariants/test_panel.py::TestExposureScalingOnlyEverReduces::test_an_underinvested_book_is_left_underinvested` fails about once in sixteen runs on a loaded machine; it did not fail in the two last whole runs.
